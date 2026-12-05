package PVE::Storage::Custom::OwfsPlugin;

# Proxmox VE storage plugin for owfs.
#
# VM disks are owfs block volumes (sparse, erasure-coded across the cluster).
# QEMU attaches them directly over NBD through the local owfs-nbd daemon:
#
#   path() -> nbd+unix:///vm-100-disk-0?socket=/run/owfs/nbd.sock
#
# so there's no kernel block device on the VM I/O path. map_volume() can still
# create a /dev/nbdX for host-side tools (and containers) via nbd-client.
#
# With "owfs-attach ublk" (Linux 6.0+, ublk_drv) disks are instead mapped to
# /dev/ublkbN by owfs-ublk when activated, and QEMU opens the stable link
# /dev/owfs/<volume>, like the RBD plugin's krbd mode. Faster for large I/O
# (see docs/benchmarks.md). Deactivation writes back and releases the lease,
# so live migration hands the disk over the same way as with NBD.
#
# Install on every node:
#   /usr/share/perl5/PVE/Storage/Custom/OwfsPlugin.pm   (this file)
#   /usr/bin/owfsctl, /usr/bin/owfs-nbd                  (owfs-nbd running as a service)
# then: systemctl restart pvedaemon pveproxy pvestatd
#
# /etc/pve/storage.cfg:
#   owfs: owfs
#       owfs-meta http://10.0.0.1:7000
#       content images
#       shared 1

use strict;
use warnings;

use File::Path qw(make_path);
use Fcntl ();
use JSON;
use PVE::Tools qw(run_command);

use base qw(PVE::Storage::Plugin);

my $OWFSCTL = '/usr/bin/owfsctl';
my $DEFAULT_SOCKET = '/run/owfs/nbd.sock';
# Overridable for tests.
our @UBLK = ('/usr/bin/owfs-ublk');
our $DEV_DIR = '/dev/owfs';
# Records of kernel NBD mappings (map_volume in NBD mode).
our $MAP_DIR = '/run/owfs/map';

# Storage plugin API version. Proxmox refuses plugins outside
# [APIVER - APIAGE, APIVER]; report the host's version when it's one we've
# checked this plugin against.
# 10: volume_snapshot_info, rename_volume. 12: qemu_blockdev_options (the
# base class handles our nbd+unix:// and /dev paths), volume_qemu_snapshot_method.
# 13: $hints on activate/map_volume. 15: $snapname on volume_resize.
# 17: vm-vol/ct-vol volume types (parse_volname uses guest_volume_vtype).
my @TESTED_APIVER = (10 .. 17);

sub api {
    my $host = eval { PVE::Storage::APIVER() };
    return $host if defined($host) && grep { $_ == $host } @TESTED_APIVER;
    return $TESTED_APIVER[0];
}

sub type { return 'owfs'; }

sub plugindata {
    return {
        # VM disks; container root/mount-point volumes are mapped to a host
        # block device (map_volume) and formatted by Proxmox.
        content => [ { images => 1, rootdir => 1 }, { images => 1 } ],
        format => [ { raw => 1 }, 'raw' ],
    };
}

sub properties {
    return {
        'owfs-meta' => {
            description => "owfs metadata service URL.",
            type => 'string',
        },
        'owfs-nbd-socket' => {
            description => "Unix socket of the local owfs-nbd daemon.",
            type => 'string',
            optional => 1,
        },
        'owfs-layout' => {
            description => "Layout of new disks: 'stripes' (default) or 'segments' (4 KiB redirect-on-write: much faster random writes). Each entry lists only disks of its own layout.",
            type => 'string',
            enum => [ 'stripes', 'segments' ],
            optional => 1,
        },
        'owfs-attach' => {
            description => "How VMs attach disks: 'nbd' (QEMU's NBD client, default) or 'ublk' (/dev/ublkbN via owfs-ublk).",
            type => 'string',
            enum => [ 'nbd', 'ublk' ],
            optional => 1,
        },
    };
}

sub options {
    return {
        'owfs-meta' => { fixed => 1 },
        'owfs-nbd-socket' => { optional => 1 },
        'owfs-attach' => { optional => 1 },
        'owfs-layout' => { optional => 1 },
        nodes => { optional => 1 },
        disable => { optional => 1 },
        content => { optional => 1 },
        shared => { optional => 1 },
    };
}

# ---------------------------------------------------------------- helpers

sub owfsctl {
    my ($scfg, @args) = @_;
    my $meta = meta_urls($scfg);
    my $out = '';
    run_command(
        [ $OWFSCTL, '--meta', $meta, '--json', @args ],
        outfunc => sub { $out .= shift() . "\n" },
        errmsg => "owfsctl @args failed",
    );
    return $out =~ /\S/ ? decode_json($out) : undef;
}

# `pct` runs with taint checks (perl -T): anything read from command
# output, files, readlink or glob must be validated before exec/unlink.
# The metadata URL list, validated (it ends up in exec arguments).
# Layout of this storage entry's disks. An entry without 'owfs-layout' means
# stripes: that is what it has always created and what list_images shows for
# it. Disks are always created with an explicit --layout, so owfsctl's own
# default (which may change) never decides what a Proxmox storage creates.
sub layout_of {
    my ($scfg) = @_;
    return $scfg->{'owfs-layout'} // 'stripes';
}

sub meta_urls {
    my ($scfg) = @_;
    my $m = $scfg->{'owfs-meta'} or die "owfs: 'owfs-meta' not configured\n";
    my ($ok) = $m =~ m!^((?:https?://[A-Za-z0-9.:\[\]_-]+/?)(?:,https?://[A-Za-z0-9.:\[\]_-]+/?)*)$!
        or die "owfs: invalid owfs-meta '$m'\n";
    return $ok;
}

sub untaint_dev {
    my ($dev) = @_;
    my ($ok) = ($dev // '') =~ m!^(/dev/(?:ublkb|nbd)\d+)$!;
    return $ok;
}

sub nbd_socket {
    my ($scfg) = @_;
    return $scfg->{'owfs-nbd-socket'} // $DEFAULT_SOCKET;
}

sub use_ublk {
    my ($scfg) = @_;
    return ($scfg->{'owfs-attach'} // 'nbd') eq 'ublk';
}

sub export_name {
    my ($class, $volname, $snapname) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    return defined($snapname) ? "$name\@$snapname" : $name;
}

# Map an export with owfs-ublk (once) and keep a stable link to it.
# Live owfs-ublk mappings: export name -> [devices] (from `owfs-ublk list`,
# so a mapping whose /dev/owfs link went missing is still found).
sub ublk_mappings {
    my $map = {};
    eval {
        run_command([ @UBLK, 'list' ], outfunc => sub {
            my ($dev, $export) = $_[0] =~ m!^(/dev/ublkb\d+)\s+([A-Za-z0-9._@-]+)\s!;
            push @{ $map->{$export} }, $dev if $dev;
        });
    };
    return $map;
}

# The owfs-ublk process serving a device (from `owfs-ublk list`).
sub ublk_server_pid {
    my ($dev) = @_;
    my $pid;
    eval {
        run_command([ @UBLK, 'list' ], outfunc => sub {
            my ($d, $p) = $_[0] =~ m!^(/dev/ublkb\d+)\s+\S+\s+pid\s+(\d+)!;
            $pid = $p if $d && $d eq $dev;
        });
    };
    return $pid;
}

sub ublk_map {
    my ($scfg, $export) = @_;
    my $link = "$DEV_DIR/$export";
    if (-l $link && -b $link) {
        my $dev = untaint_dev(readlink($link));
        return $dev if $dev;
    }
    unlink $link;
    # Already mapped (e.g. the link step failed earlier): reuse it.
    my ($dev) = @{ ublk_mappings()->{$export} // [] };
    if (!$dev) {
        my $meta = meta_urls($scfg);
        $dev = '';
        run_command([ @UBLK, '--meta', $meta, 'map', $export ],
            outfunc => sub { $dev = shift if $_[0] =~ m!^/dev/! },
            errmsg => "owfs-ublk map $export failed");
        $dev = untaint_dev($dev) // die "owfs: owfs-ublk printed no device for $export\n";
    }
    eval {
        make_path($DEV_DIR);
        symlink($dev, $link) or die "owfs: can't link $link -> $dev: $!\n";
    };
    if (my $err = $@) {
        # Don't leave a device (and its serving process) nobody can find.
        eval { run_command([ @UBLK, 'unmap', $dev ]) };
        die $err;
    }
    return $dev;
}

sub ublk_unmap {
    my ($export) = @_;
    my $link = "$DEV_DIR/$export";
    my @devs;
    if (-l $link) {
        my $dev = untaint_dev(readlink($link));
        push @devs, $dev if $dev && -b $dev;
    } else {
        # No link: look for a mapping anyway (a failed map, a lost link).
        @devs = @{ ublk_mappings()->{$export} // [] };
    }
    run_command([ @UBLK, 'unmap', $_ ], errmsg => "owfs-ublk unmap $_ failed") for @devs;
    unlink $link;
    return 1;
}

# ------------------------------------------------------------- volume names

# Volume names: "vm-100-disk-0", "base-100-disk-0" (template), or a linked
# clone "base-100-disk-0/vm-101-disk-0" (base prefix is Proxmox bookkeeping;
# the owfs volume is "vm-101-disk-0").
sub parse_volname {
    my ($class, $volname) = @_;
    if ($volname =~ m!^((base-(\d+)-[A-Za-z0-9._-]+)/)?((base)?(vm)?-(\d+)-[A-Za-z0-9._-]+)$!) {
        # API 17+ distinguishes vm-vol / vm-state / ct-vol; older: 'images'.
        my $vtype = $class->can('guest_volume_vtype') ? $class->guest_volume_vtype('raw', $4) : 'images';
        return ($vtype, $4, $7, $2, $3, $5, 'raw');
    }
    die "unable to parse owfs volume name '$volname'\n";
}

sub path {
    my ($class, $scfg, $volname, $storeid, $snapname) = @_;
    my ($vtype, $name, $vmid) = $class->parse_volname($volname);
    # Snapshots are exported read-only as "<volume>@<snapshot>".
    my $export = $class->export_name($volname, $snapname);
    return ("$DEV_DIR/$export", $vmid, $vtype) if use_ublk($scfg);
    my $sock = nbd_socket($scfg);
    return ("nbd+unix:///$export?socket=$sock", $vmid, $vtype);
}

# ------------------------------------------------------------ images

sub alloc_image {
    my ($class, $storeid, $scfg, $vmid, $fmt, $name, $size_kib) = @_;
    die "owfs: unsupported format '$fmt' (only raw)\n" if $fmt ne 'raw';
    if (defined($name)) {
        my (undef, undef, $owner) = $class->parse_volname($name);
        die "owfs: volume '$name' does not belong to VM $vmid\n" if $owner != $vmid;
    } else {
        $name = $class->find_free_diskname($storeid, $scfg, $vmid, $fmt);
    }
    owfsctl($scfg, 'volume', 'create', $name, '--size', $size_kib * 1024, '--layout', layout_of($scfg));
    return $name;
}

sub free_image {
    my ($class, $storeid, $scfg, $volname, $isBase, $format) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    # Disconnect host block devices still attached to it (or its snapshots)
    # on this node, so nothing keeps serving a deleted volume.
    for my $found (glob("$MAP_DIR/$name"), glob("$MAP_DIR/$name\@*")) {
        my ($record) = $found =~ m!^(\Q$MAP_DIR\E/[A-Za-z0-9._@-]+)$! or next;
        next if !-f $record;
        my $dev = untaint_dev(eval { PVE::Tools::file_get_contents($record) } =~ s/\s+$//r);
        eval { run_command([ 'nbd-client', '-d', $dev ]) } if $dev && $dev =~ m!/nbd! && -b $dev;
        unlink $record;
    }
    if (use_ublk($scfg)) {
        my $maps = ublk_mappings();
        for my $export (grep { $_ eq $name || index($_, "$name\@") == 0 } keys %$maps) {
            ublk_unmap($export);
        }
    }
    owfsctl($scfg, 'volume', 'delete', $name);
    return undef;
}

# Disk names are unique per cluster, not per storage entry.
sub find_free_diskname {
    my ($class, $storeid, $scfg, $vmid, $fmt, $add_fmt_suffix) = @_;
    my %used = map { $_->{name} => 1 } @{ owfsctl($scfg, 'volume', 'list') // [] };
    for my $i (0 .. 999) {
        my $name = "vm-$vmid-disk-$i";
        return $name if !$used{$name};
    }
    die "owfs: no free disk name for VM $vmid\n";
}

sub list_images {
    my ($class, $storeid, $scfg, $vmid, $vollist, $cache) = @_;
    my $vols = owfsctl($scfg, 'volume', 'list') // [];
    my %wanted = map { $_ => 1 } @{ $vollist // [] };
    my $res = [];
    # Several storage entries may point at one cluster (one per layout):
    # each lists only volumes of its own layout, so Proxmox never sees a disk
    # twice. (Free names are still checked cluster-wide: find_free_diskname.)
    my $layout = layout_of($scfg);
    for my $v (@$vols) {
        next if ($v->{layout} // 'stripes') ne $layout;
        my ($owner) = $v->{name} =~ m/^(?:vm|base)-(\d+)-/ or next; # not a Proxmox disk
        next if defined($vmid) && $owner != $vmid;
        my $volname = $v->{name};
        my $parent;
        my $origin = $v->{origin} && $v->{origin}->{volume};
        if ($origin && $origin =~ m/^base-/) {   # linked clone of a template
            $volname = "$origin/$v->{name}";
            $parent = "$storeid:$origin";
        }
        my $volid = "$storeid:$volname";
        next if $vollist && !$wanted{$volid};
        my $info = { volid => $volid, format => 'raw', size => $v->{size}, vmid => $owner };
        $info->{parent} = $parent if $parent;
        push @$res, $info;
    }
    return $res;
}

sub volume_size_info {
    my ($class, $scfg, $storeid, $volname, $timeout) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    my $v = owfsctl($scfg, 'volume', 'info', $name);
    # Volumes are sparse; we don't track per-volume allocation yet.
    return wantarray ? ($v->{size}, 'raw', $v->{size}, undef) : $v->{size};
}

sub volume_resize {
    my ($class, $scfg, $storeid, $volname, $size, $running, $snapname) = @_;
    die "owfs: resizing a snapshot is not supported\n" if defined($snapname);
    my (undef, $name) = $class->parse_volname($volname);
    # Online: qemu-server issues QEMU's block_resize after this returns.
    # QEMU's NBD client can't grow a disk; a ublk device can (owfs-ublk
    # grows it live), so wait until the kernel sees the new size.
    if ($running && !use_ublk($scfg)) {
        die "owfs: online resize needs 'owfs-attach ublk' (QEMU's NBD client can't grow a disk); "
            . "shut the VM down to resize it\n";
    }
    owfsctl($scfg, 'volume', 'resize', $name, '--size', $size);
    # A ublk device mapped on this node (a running VM, or one Proxmox
    # activated just to resize it) must show the new size before anyone opens
    # it again: tell its server to re-check now, then wait for the kernel.
    if (use_ublk($scfg)) {
        for my $dev ($class->host_mappings($scfg, $name)) {
            my ($blk) = $dev =~ m!/dev/(ublkb\d+)$! or next;
            my $pid = ublk_server_pid($dev);
            kill('HUP', $pid) if $pid;
            my $grown = 0;
            for (1 .. 150) {
                my $sectors = eval { PVE::Tools::file_get_contents("/sys/block/$blk/size") } // 0;
                if ($sectors * 512 >= $size) { $grown = 1; last }
                select(undef, undef, undef, 0.1);
            }
            die "owfs: $dev did not grow to $size bytes (kernel without ublk UPDATE_SIZE?)\n" if !$grown;
        }
    }
    return undef;
}

# Snapshots for replication/UI: name -> { id, timestamp }.
sub volume_snapshot_info {
    my ($class, $scfg, $storeid, $volname) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    my $list = owfsctl($scfg, 'volume', 'snapshot', 'list', $name) // [];
    my $info = {};
    my $id = 0;
    for my $s (sort { $a->{created_ns} <=> $b->{created_ns} } @$list) {
        $info->{ $s->{name} } = {
            id => ++$id,
            timestamp => int($s->{created_ns} / 1_000_000_000),
            'virtual-size' => $s->{size},
        };
    }
    return $info;
}

# Raw disks: snapshots are taken by the storage, not QEMU.
sub volume_qemu_snapshot_method { return 'storage'; }

sub rename_snapshot {
    die "owfs: renaming snapshots is not supported\n";
}

sub check_connection {
    my ($class, $storeid, $scfg) = @_;
    return eval { owfsctl($scfg, 'status'); 1 } ? 1 : 0;
}

# ----------------------------------------------- export / import

# 'raw+size': an 8-byte little-endian size, then the raw contents (the
# format Proxmox uses between storages: move-volume, pvesm export/import).
sub volume_export_formats {
    my ($class, $scfg, $storeid, $volname, $snapshot, $base_snapshot, $with_snapshots) = @_;
    return () if defined($base_snapshot) || $with_snapshots;
    return ('raw+size');
}

sub volume_import_formats {
    my ($class, $scfg, $storeid, $volname, $snapshot, $base_snapshot, $with_snapshots) = @_;
    return () if defined($base_snapshot) || $with_snapshots;
    return ('raw+size');
}

sub volume_export {
    my ($class, $scfg, $storeid, $fh, $volname, $format, $snapshot, $base_snapshot, $with_snapshots) = @_;
    die "owfs: unsupported export format '$format'\n" if $format ne 'raw+size';
    die "owfs: incremental/with-snapshots export not supported\n" if defined($base_snapshot) || $with_snapshots;
    my $export = $class->export_name($volname, $snapshot);
    my (undef, $name) = $class->parse_volname($volname);
    my $size = owfsctl($scfg, 'volume', 'info', $name)->{size};
    syswrite($fh, pack('Q<', $size), 8) == 8 or die "owfs: export header write failed: $!\n";
    my $meta = meta_urls($scfg);
    run_command([ $OWFSCTL, '--meta', $meta, 'volume', 'export', $export ],
        output => '>&' . fileno($fh), errmsg => "owfs: export of $export failed");
    return;
}

sub volume_import {
    my ($class, $scfg, $storeid, $fh, $volname, $format, $snapshot, $base_snapshot, $with_snapshots, $allow_rename) = @_;
    die "owfs: unsupported import format '$format'\n" if $format ne 'raw+size';
    die "owfs: incremental/with-snapshots import not supported\n" if defined($base_snapshot) || $with_snapshots;
    my (undef, $name, $vmid) = $class->parse_volname($volname);
    my $hdr = '';
    sysread($fh, $hdr, 8) == 8 or die "owfs: import header read failed\n";
    my ($size) = unpack('Q<', $hdr) =~ /^(\d+)$/ or die "owfs: bad import header\n";
    if (eval { owfsctl($scfg, 'volume', 'info', $name) }) {
        die "owfs: volume $name already exists\n" if !$allow_rename;
        $name = $class->find_free_diskname($storeid, $scfg, $vmid, 'raw');
    }
    my $meta = meta_urls($scfg);
    run_command([ $OWFSCTL, '--meta', $meta, 'volume', 'import', $name, '--size', $size, '--layout', layout_of($scfg) ],
        input => '<&' . fileno($fh), errmsg => "owfs: import into $name failed");
    return "$storeid:$name";
}

# Same feature model as Proxmox's RBD plugin: snapshots are instant and
# copy-on-write; templates + linked clones share stripes until written.
my $FEATURES = {
    snapshot => { current => 1, snap => 1 },
    clone => { base => 1, snap => 1 },
    template => { current => 1 },
    copy => { base => 1, current => 1, snap => 1 },
    sparseinit => { base => 1, current => 1 },
    rename => { current => 1 },
};

sub volume_has_feature {
    my ($class, $scfg, $feature, $storeid, $volname, $snapname, $running, $opts) = @_;
    my (undef, undef, undef, undef, undef, $isBase) = $class->parse_volname($volname);
    my $key = defined($snapname) ? 'snap' : $isBase ? 'base' : 'current';
    return undef if !($FEATURES->{$feature} && $FEATURES->{$feature}->{$key});
    # Linked clones of segment volumes need cluster feature level 4 (older
    # clusters: Proxmox falls back to a full clone). Templates are only
    # useful for linked clones, so the same.
    if ($feature eq 'clone' || $feature eq 'template') {
        my (undef, $name) = $class->parse_volname($volname);
        my $info = eval { owfsctl($scfg, 'volume', 'info', $name) };
        return undef if $info && ($info->{layout} // 'stripes') eq 'segments' && cluster_level($scfg) < 4;
    }
    return 1;
}

# The cluster's feature level (cached for a minute per process).
my %LEVEL;
sub cluster_level {
    my ($scfg) = @_;
    my $key = $scfg->{'owfs-meta'} // '';
    my $c = $LEVEL{$key};
    return $c->[0] if $c && time() - $c->[1] < 60;
    my $level = eval { owfsctl($scfg, 'cluster', 'level')->{level} } // 0;
    $LEVEL{$key} = [ $level, time() ];
    return $level;
}

sub volume_snapshot {
    my ($class, $scfg, $storeid, $volname, $snap) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    owfsctl($scfg, 'volume', 'snapshot', 'create', $name, $snap);
    return undef;
}

sub volume_snapshot_rollback {
    my ($class, $scfg, $storeid, $volname, $snap) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    # A host block device still attached on this node (a stopped container's
    # rootfs, a failed deactivation) would keep serving pre-rollback data from
    # the kernel's page cache: detach it first, or refuse if it's in use.
    for my $dev ($class->host_mappings($scfg, $name)) {
        die "owfs: $volname is in use on this node ($dev); stop the guest first\n" if dev_busy($dev);
    }
    $class->unmap_volume(undef, $scfg, $volname);
    owfsctl($scfg, 'volume', 'snapshot', 'rollback', $name, $snap);
    return undef;
}

# Host block devices currently serving volume `name` on this node.
sub host_mappings {
    my ($class, $scfg, $name) = @_;
    my @devs;
    if (use_ublk($scfg)) {
        push @devs, @{ ublk_mappings()->{$name} // [] };
    } elsif (-f "$MAP_DIR/$name") {
        my $dev = untaint_dev(PVE::Tools::file_get_contents("$MAP_DIR/$name") =~ s/\s+$//r);
        push @devs, $dev if $dev && -b $dev;
    }
    return @devs;
}

sub volume_snapshot_delete {
    my ($class, $scfg, $storeid, $volname, $snap, $running) = @_;
    my (undef, $name) = $class->parse_volname($volname);
    owfsctl($scfg, 'volume', 'snapshot', 'delete', $name, $snap);
    return undef;
}

# Convert a VM disk into a template base: rename vm-* -> base-* and freeze it
# with a "__base__" snapshot that linked clones are made from.
sub create_base {
    my ($class, $storeid, $scfg, $volname) = @_;
    my ($vtype, $name, $vmid, $basename, $basevmid, $isBase) = $class->parse_volname($volname);
    die "create_base not possible with base image\n" if $isBase;
    die "create_base not possible on a linked clone\n" if $basename;
    (my $newname = $name) =~ s/^vm-/base-/;
    owfsctl($scfg, 'volume', 'rename', $name, $newname);
    owfsctl($scfg, 'volume', 'snapshot', 'create', $newname, '__base__');
    return $newname;
}

sub clone_image {
    my ($class, $scfg, $storeid, $volname, $vmid, $snap) = @_;
    my ($vtype, $basename, $basevmid, undef, undef, $isBase) = $class->parse_volname($volname);
    die "$volname is not a base image and no snapshot was given\n" if !$isBase && !defined($snap);
    $snap //= '__base__';
    my $name = $class->find_free_diskname($storeid, $scfg, $vmid, 'raw');
    owfsctl($scfg, 'volume', 'clone', $basename, $snap, $name);
    return $isBase ? "$basename/$name" : $name;
}

sub rename_volume {
    my ($class, $scfg, $storeid, $source_volname, $target_vmid, $target_volname) = @_;
    my (undef, $name, undef, $base) = $class->parse_volname($source_volname);
    $target_volname //= $class->find_free_diskname($storeid, $scfg, $target_vmid, 'raw');
    owfsctl($scfg, 'volume', 'rename', $name, $target_volname);
    return "$storeid:" . ($base ? "$base/" : '') . $target_volname;
}

# ------------------------------------------------------------ storage

sub status {
    my ($class, $storeid, $scfg, $cache) = @_;
    my $c = eval { owfsctl($scfg, 'status') };
    if (my $err = $@) {
        warn "owfs: status failed: $err";
        return (0, 0, 0, 0); # inactive
    }
    return ($c->{total}, $c->{available}, $c->{used}, $c->{nodes_up} > 0 ? 1 : 0);
}

sub activate_storage {
    my ($class, $storeid, $scfg, $cache) = @_;
    if (use_ublk($scfg)) {
        run_command([ 'modprobe', 'ublk_drv' ]) if !-e '/dev/ublk-control';
        die "owfs: no /dev/ublk-control (kernel without ublk?)\n" if !-e '/dev/ublk-control';
        return 1;
    }
    my $sock = nbd_socket($scfg);
    die "owfs: owfs-nbd is not running (no socket at $sock)\n" if !-S $sock;
    return 1;
}

sub deactivate_storage { return 1; }

# NBD: QEMU connects on its own, nothing to do. ublk: map before QEMU opens
# the path; unmap after it's done (writes back, releases the write lease).
sub activate_volume {
    my ($class, $storeid, $scfg, $volname, $snapname, $cache) = @_;
    ublk_map($scfg, $class->export_name($volname, $snapname)) if use_ublk($scfg);
    return 1;
}

sub deactivate_volume {
    my ($class, $storeid, $scfg, $volname, $snapname, $cache) = @_;
    if (use_ublk($scfg)) {
        ublk_unmap($class->export_name($volname, $snapname));
    } else {
        # A kernel NBD device left by map_volume (containers): deactivation
        # means nothing on this node uses it, and a stale connection would
        # keep the volume busy here (ext4 MMP refuses the mount elsewhere).
        $class->unmap_volume($storeid, $scfg, $volname, $snapname);
    }
    return 1;
}

# ----------------------------------------------- kernel block devices


sub map_volume {
    my ($class, $storeid, $scfg, $volname, $snapname) = @_;
    return ublk_map($scfg, $class->export_name($volname, $snapname)) if use_ublk($scfg);
    my (undef, $name) = $class->parse_volname($volname);
    $name .= "\@$snapname" if defined($snapname);
    my $record = "$MAP_DIR/$name";
    if (-f $record) {
        my $dev = untaint_dev(PVE::Tools::file_get_contents($record) =~ s/\s+$//r);
        return $dev if $dev && -b $dev;
    }
    run_command([ 'modprobe', 'nbd' ]);
    my $dev;
    for my $i (0 .. 127) {
        next if -e "/sys/block/nbd$i/pid"; # in use
        next if !-b "/dev/nbd$i";
        $dev = "/dev/nbd$i";
        last;
    }
    die "owfs: no free /dev/nbd device\n" if !$dev;
    run_command([ 'nbd-client', '-unix', nbd_socket($scfg), '-N', $name, $dev ],
        errmsg => "nbd-client failed for $name");
    eval {
        make_path($MAP_DIR);
        PVE::Tools::file_set_contents($record, "$dev\n");
    };
    if (my $err = $@) {
        # Never leave a connected device nobody knows about.
        eval { run_command([ 'nbd-client', '-d', $dev ]) };
        die $err;
    }
    return $dev;
}

sub unmap_volume {
    my ($class, $storeid, $scfg, $volname, $snapname) = @_;
    return ublk_unmap($class->export_name($volname, $snapname)) if use_ublk($scfg);
    my (undef, $name) = $class->parse_volname($volname);
    $name .= "\@$snapname" if defined($snapname);
    my $record = "$MAP_DIR/$name";
    return 1 if !-f $record;
    my $dev = untaint_dev(PVE::Tools::file_get_contents($record) =~ s/\s+$//r);
    nbd_disconnect($dev) if $dev;
    unlink $record;
    return 1;
}

# Is a block device mounted (in any mount namespace: a container's rootfs
# isn't in our /proc/mounts), held by device-mapper/md, or opened
# exclusively? The kernel refuses an O_EXCL open of such a device.
sub dev_busy {
    my ($dev) = @_;
    return 0 if !-b $dev;
    if (sysopen(my $fh, $dev, Fcntl::O_RDONLY() | Fcntl::O_EXCL())) {
        close($fh);
        return 0;
    }
    return $!{EBUSY} ? 1 : 0;
}

# Disconnect a kernel NBD device and wait until the kernel lets go of it.
# The owfs side writes back on its own after the disconnect (and rides out
# brief cluster restarts), so nothing here waits for the data path.
sub nbd_disconnect {
    my ($dev) = @_;
    my ($n) = $dev =~ m!^/dev/nbd(\d+)$! or return;
    die "owfs: $dev is in use on this node (mounted or opened exclusively); not disconnecting\n" if dev_busy($dev);
    for my $try (1 .. 5) {
        return if !-e "/sys/block/nbd$n/pid";
        eval { run_command([ 'nbd-client', '-d', $dev ], outfunc => sub {}, errfunc => sub {}) };
        for (1 .. 20) {
            return if !-e "/sys/block/nbd$n/pid";
            select(undef, undef, undef, 0.1);
        }
    }
    die "owfs: $dev is still connected after 5 disconnect attempts (in use? check mounts/holders)\n";
}

1;
