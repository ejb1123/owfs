#!/usr/bin/perl
# OwfsPlugin with "owfs-layout segments": new disks are segment-log volumes;
# snapshots, snapshot reads and rollback work through the plugin; linked
# clones and templates are offered once the cluster is at feature level 4
# (below that, Proxmox falls back to a full clone).
#   OWFS_META=... OWFS_NBD_SOCKET=... prove -I t/lib -I . t/plugin-segments.t
use strict;
use warnings;
use Test::More;

use PVE::Storage;
use PVE::Storage::Custom::OwfsPlugin;

my $P = 'PVE::Storage::Custom::OwfsPlugin';
my ($meta) = ($ENV{OWFS_META} // '') =~ /^(.+)$/ or plan skip_all => 'set OWFS_META';
my $scfg = { 'owfs-meta' => $meta, 'owfs-layout' => 'segments',
             'owfs-nbd-socket' => (($ENV{OWFS_NBD_SOCKET} // '/run/owfs/nbd.sock') =~ /^(.+)$/)[0] };
my $sid = 'owfs';
sub sh { my $out = `@_ 2>&1`; return ($? >> 8, $out); }

my $d = $P->alloc_image($sid, $scfg, 700, 'raw', undef, 64 * 1024);
is($d, 'vm-700-disk-0', 'allocated');
my $info = PVE::Storage::Custom::OwfsPlugin::owfsctl($scfg, 'volume', 'info', $d);
is($info->{layout}, 'segments', 'created with the segment layout');

my ($path) = $P->path($scfg, $d, $sid);
my ($rc, $out) = sh("qemu-io -f raw -c 'write -P 0x11 0 8M' -c flush '$path'");
is($rc, 0, 'QEMU writes a segment volume') or diag $out;

ok($P->volume_has_feature($scfg, 'snapshot', $sid, $d), 'snapshots offered');
my $level = PVE::Storage::Custom::OwfsPlugin::cluster_level($scfg);
is(!!$P->volume_has_feature($scfg, 'clone', $sid, $d, 'snap1'), $level >= 4, "linked clone offered iff level >= 4 (level $level)");
is(!!$P->volume_has_feature($scfg, 'template', $sid, $d), $level >= 4, 'template likewise');
ok($P->volume_has_feature($scfg, 'copy', $sid, $d), 'full copy offered');

$P->volume_snapshot($scfg, $sid, $d, 'snap1');
($rc, $out) = sh("qemu-io -f raw -c 'write -P 0x22 0 8M' -c flush '$path'");
is($rc, 0, 'overwrite after the snapshot') or diag $out;
my ($spath) = $P->path($scfg, $d, $sid, 'snap1');
($rc, $out) = sh("qemu-io -f raw -r -c 'read -P 0x11 0 8M' '$spath'");
unlike($out, qr/verification failed|error/i, 'snapshot still has the old data') or diag $out;

$P->volume_snapshot_rollback($scfg, $sid, $d, 'snap1');
($rc, $out) = sh("qemu-io -f raw -r -c 'read -P 0x11 0 8M' '$path'");
unlike($out, qr/verification failed|error/i, 'rollback restored it') or diag $out;

$P->volume_snapshot_delete($scfg, $sid, $d, 'snap1');
($rc) = sh("qemu-img info '$spath'");
isnt($rc, 0, 'deleted snapshot is gone');

SKIP: {
    skip "linked clones need cluster level 4 (is $level)", 6 if $level < 4;
    # Template + linked clone, the way Proxmox does it.
    my $base = $P->create_base($sid, $scfg, $d);
    is($base, 'base-700-disk-0', 'template (create_base)');
    my $clone = $P->clone_image($scfg, $sid, $base, 701);
    is($clone, 'base-700-disk-0/vm-701-disk-0', 'linked clone');
    my ($cpath) = $P->path($scfg, $clone, $sid);
    ($rc, $out) = sh("qemu-io -f raw -r -c 'read -P 0x11 0 8M' '$cpath'");
    unlike($out, qr/verification failed|error/i, 'clone reads the template data') or diag $out;
    ($rc, $out) = sh("qemu-io -f raw -c 'write -P 0x33 0 4M' -c flush '$cpath'");
    is($rc, 0, 'clone writes') or diag $out;
    my ($bpath) = $P->path($scfg, $base, $sid);
    ($rc, $out) = sh("qemu-io -f raw -r -c 'read -P 0x11 0 8M' '$bpath'");
    unlike($out, qr/verification failed|error/i, 'template untouched') or diag $out;
    eval { $P->free_image($sid, $scfg, $base) };
    like($@, qr/linked clones/, 'template with clones is not deleted');
    $P->free_image($sid, $scfg, $clone);
    $d = $base;
}

$P->free_image($sid, $scfg, $d);
ok(!grep({ $_->{volid} =~ /-700-disk-0$/ } @{ $P->list_images($sid, $scfg, 700) }), 'freed');
done_testing();
