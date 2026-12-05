#!/usr/bin/perl
# Drives OwfsPlugin against a real owfs cluster (OWFS_META) and hands the
# path it returns to QEMU's own tools, which is exactly what qemu-server does.
#   OWFS_META=http://127.0.0.1:7000 OWFS_NBD_SOCKET=/tmp/nbd.sock prove -I t/lib -I . t/plugin.t
use strict;
use warnings;
use Test::More;

use PVE::Storage;
use PVE::Storage::Custom::OwfsPlugin;

my $P = 'PVE::Storage::Custom::OwfsPlugin';
my ($meta) = ($ENV{OWFS_META} // '') =~ /^(.+)$/ or plan skip_all => 'set OWFS_META';
my $scfg = { 'owfs-meta' => $meta, 'owfs-nbd-socket' => (($ENV{OWFS_NBD_SOCKET} // '/run/owfs/nbd.sock') =~ /^(.+)$/)[0] };
my $sid = 'owfs';

sub qemu {   # run a QEMU tool, return (exit code, output)
    my $out = `@_ 2>&1`;
    return ($? >> 8, $out);
}

is($P->type, 'owfs', 'type');
is($P->api, 11, 'reports host API version when tested');
is_deeply([ ($P->parse_volname('vm-100-disk-0'))[0..2] ], [ 'images', 'vm-100-disk-0', 100 ], 'parse_volname');
ok(!eval { $P->parse_volname('../../etc/passwd'); 1 }, 'parse_volname rejects junk');

ok($P->activate_storage($sid, $scfg), 'activate_storage sees the nbd socket');

my $d0 = $P->alloc_image($sid, $scfg, 100, 'raw', undef, 64 * 1024); # KiB -> 64 MiB
my $d1 = $P->alloc_image($sid, $scfg, 100, 'raw', undef, 16 * 1024);
is($d0, 'vm-100-disk-0', 'first free disk name');
is($d1, 'vm-100-disk-1', 'next free disk name');
# An entry without 'owfs-layout' creates stripe volumes explicitly, whatever
# owfsctl's own default is: it lists only stripe volumes (list_images).
is(PVE::Storage::Custom::OwfsPlugin::owfsctl($scfg, 'volume', 'info', $d0)->{layout} // 'stripes', 'stripes',
   'no owfs-layout: disk created as stripes');
$P->alloc_image($sid, $scfg, 200, 'raw', 'vm-200-disk-7', 1024);
ok(!eval { $P->alloc_image($sid, $scfg, 100, 'raw', 'vm-200-disk-8', 1024); 1 }, 'name must match the VM');

my $mine = $P->list_images($sid, $scfg, 100);
is_deeply([ sort map { $_->{volid} } @$mine ], [ "$sid:vm-100-disk-0", "$sid:vm-100-disk-1" ], 'list_images filters by vmid');
# The cluster is shared (other tests, agents, the Proxmox lab): count only
# this test's VM ids.
sub ours { [ grep { $_->{vmid} =~ /^(100|200|300)$/ } @{ $P->list_images($sid, $scfg, undef) } ] }
is(scalar(@{ ours() }), 3, 'list_images all');
is($P->volume_size_info($scfg, $sid, $d0), 64 << 20, 'volume_size_info (bytes)');

$P->volume_resize($scfg, $sid, $d0, 128 << 20, 0);
is($P->volume_size_info($scfg, $sid, $d0), 128 << 20, 'volume_resize grows');

my ($total, $free, $used, $active) = $P->status($sid, $scfg);
ok($active && $total > 0 && $free <= $total, "status: total=$total free=$free used=$used");

my ($path) = $P->path($scfg, $d0, $sid);
like($path, qr{^nbd\+unix:///vm-100-disk-0\?socket=/}, "path is an NBD URI: $path");

# --- QEMU uses the path exactly as returned (qemu-server puts it in -drive file=...)
my ($rc, $out) = qemu("qemu-img info --output=json '$path'");
is($rc, 0, 'qemu-img info opens the volume') or diag $out;
like($out, qr/"virtual-size":\s*134217728/, 'QEMU sees the resized size');

($rc, $out) = qemu("qemu-io -f raw -c 'write -P 0xab 1M 4M' -c 'write -P 0xcd 100M 512k' -c flush '$path'");
is($rc, 0, 'qemu-io write + flush') or diag $out;
($rc, $out) = qemu("qemu-io -f raw -r -c 'read -P 0xab 1M 4M' -c 'read -P 0xcd 100M 512k' -c 'read -P 0 0 1M' '$path'");
is($rc, 0, 'qemu-io reads back patterns in a new connection (and zeros in a hole)') or diag $out;
unlike($out, qr/Pattern verification failed/, 'patterns verified');

# qemu-img convert = Proxmox "move disk" / import
my ($p1) = $P->path($scfg, $d1, $sid);
$P->volume_resize($scfg, $sid, $d1, 128 << 20, 0);
($rc, $out) = qemu("qemu-img convert -n -O raw '$path' '$p1'");
is($rc, 0, 'qemu-img convert between owfs volumes') or diag $out;
($rc, $out) = qemu("qemu-img compare '$path' '$p1'");
is($rc, 0, 'copied volume is identical') or diag $out;

# --- snapshots: QEMU reads the snapshot path, rollback restores it
ok($P->volume_has_feature($scfg, 'snapshot', $sid, $d0), 'snapshot feature');
$P->volume_snapshot($scfg, $sid, $d0, 'snap1');
($rc, $out) = qemu("qemu-io -f raw -c 'write -P 0x11 1M 4M' -c flush '$path'");
is($rc, 0, 'overwrite after snapshot') or diag $out;
my ($spath) = $P->path($scfg, $d0, $sid, 'snap1');
like($spath, qr{/vm-100-disk-0\@snap1\?}, "snapshot path: $spath");
($rc, $out) = qemu("qemu-io -f raw -r -c 'read -P 0xab 1M 4M' '$spath'");
is($rc, 0, 'snapshot still has the old data') or diag $out;
unlike($out, qr/verification failed/, 'snapshot content verified');
($rc, $out) = qemu("qemu-io -f raw -c 'write -P 0x22 0 4k' '$spath'");
like($out, qr/Permission denied|Operation not permitted|read-only/i, 'snapshot is read-only (QEMU refuses to open it for writing)');
$P->volume_snapshot_rollback($scfg, $sid, $d0, 'snap1');
($rc, $out) = qemu("qemu-io -f raw -r -c 'read -P 0xab 1M 4M' '$path'");
unlike($out, qr/verification failed/, 'rollback restored the snapshot');
$P->volume_snapshot_delete($scfg, $sid, $d0, 'snap1');
my ($gone_rc) = qemu("qemu-img info '$spath'");
isnt($gone_rc, 0, 'deleted snapshot is gone');

# --- template + linked clone, the Proxmox "clone VM from template" flow
my $base = $P->create_base($sid, $scfg, $d0);
is($base, 'base-100-disk-0', 'create_base renames to base-*');
ok($P->volume_has_feature($scfg, 'clone', $sid, $base), 'clone from base supported');
ok(!$P->volume_has_feature($scfg, 'snapshot', $sid, $base), 'no snapshots of a base');
my $clone = $P->clone_image($scfg, $sid, $base, 300);
is($clone, 'base-100-disk-0/vm-300-disk-0', 'linked clone volname carries its base');
my ($cpath) = $P->path($scfg, $clone, $sid);
like($cpath, qr{^nbd\+unix:///vm-300-disk-0\?}, 'clone path is the clone volume');
($rc, $out) = qemu("qemu-io -f raw -c 'read -P 0xab 1M 4M' -c 'write -P 0x33 1M 1M' -c flush '$cpath'");
is($rc, 0, 'clone starts with template data and is writable') or diag $out;
my ($bpath) = $P->path($scfg, $base, $sid);
($rc, $out) = qemu("qemu-io -f raw -r -c 'read -P 0xab 1M 4M' '$bpath'");
unlike($out, qr/verification failed/, 'template unaffected by clone writes');
my ($ci) = grep { $_->{vmid} == 300 } @{ $P->list_images($sid, $scfg, 300) };
is($ci->{volid}, "$sid:base-100-disk-0/vm-300-disk-0", 'list_images reports the linked clone');
is($ci->{parent}, "$sid:base-100-disk-0", 'with its parent');

# --- cleanup
$P->free_image($sid, $scfg, $_) for ($clone, $base, $d1, 'vm-200-disk-7');
is(scalar(@{ ours() }), 0, 'free_image removes volumes');

done_testing();
