#!/usr/bin/perl
# OwfsPlugin with "owfs-attach ublk": activate maps the disk to /dev/ublkbN
# (via the real owfs-ublk), path() is the stable /dev/owfs link QEMU opens,
# deactivate unmaps. Needs root for owfs-ublk (run through sudo here):
#   OWFS_META=... OWFS_UBLK="sudo env OWFS_TOKEN=... /path/owfs-ublk" prove -I t/lib -I . t/plugin-ublk.t
use strict;
use warnings;
use Test::More;
use File::Temp qw(tempdir);

use PVE::Storage;
use PVE::Storage::Custom::OwfsPlugin;

my $P = 'PVE::Storage::Custom::OwfsPlugin';
my ($meta) = ($ENV{OWFS_META} // '') =~ /^(.+)$/ or plan skip_all => 'set OWFS_META';
$ENV{OWFS_UBLK} or plan skip_all => 'set OWFS_UBLK (owfs-ublk command, as root)';
@PVE::Storage::Custom::OwfsPlugin::UBLK = map { /^(.+)$/ } split ' ', $ENV{OWFS_UBLK};
$PVE::Storage::Custom::OwfsPlugin::DEV_DIR = tempdir(CLEANUP => 1);
my $dir = $PVE::Storage::Custom::OwfsPlugin::DEV_DIR;
my $scfg = { 'owfs-meta' => $meta, 'owfs-attach' => 'ublk' };
my $sid = 'owfs';

sub sh { my $out = `@_ 2>&1`; return ($? >> 8, $out); }

ok($P->activate_storage($sid, $scfg), 'activate_storage finds /dev/ublk-control');
my $d = $P->alloc_image($sid, $scfg, 500, 'raw', undef, 32 * 1024);
my ($path) = $P->path($scfg, $d, $sid);
is($path, "$dir/vm-500-disk-0", 'path is the stable link');
ok(!-e $path, 'not mapped before activation');

$P->activate_volume($sid, $scfg, $d);
ok(-l $path && -b $path, 'activate_volume maps it');
like(readlink($path), qr{^/dev/ublkb\d+$}, 'link points at a ublk device: ' . readlink($path));
$P->activate_volume($sid, $scfg, $d);
is(scalar(grep { -l } glob("$dir/*")), 1, 'activating twice maps once');

# QEMU opens the path exactly as returned.
my ($rc, $out) = sh("sudo qemu-io -f raw -c 'write -P 0x5a 0 8M' -c flush '$path'");
is($rc, 0, 'QEMU writes through the ublk path') or diag $out;
($rc, $out) = sh("sudo qemu-io -f raw -r -c 'read -P 0x5a 0 8M' '$path'");
unlike($out, qr/verification failed|error/i, 'and reads it back');

# Online resize while mapped (the VM would be running): the ublk device
# grows live, so QEMU's block_resize can follow.
my $dev0 = readlink($path);
my ($blk) = $dev0 =~ m!/dev/(ublkb\d+)$!;
$P->volume_resize($scfg, $sid, $d, 64 << 20, 1);
($rc, $out) = sh("cat /sys/block/$blk/size");
is($out * 512, 64 << 20, "online resize grew $dev0 to 64 MiB");
($rc, $out) = sh("sudo qemu-io -f raw -c 'write -P 0x6b 60M 1M' -c flush '$path'");
is($rc, 0, 'writes past the old end work') or diag $out;

$P->volume_snapshot($scfg, $sid, $d, 's1');
my ($spath) = $P->path($scfg, $d, $sid, 's1');
$P->activate_volume($sid, $scfg, $d, 's1');
ok(-b $spath, 'snapshot activates as its own device');
($rc, $out) = sh("sudo blockdev --getro '$spath'");
is($out + 0, 1, 'snapshot device is read-only');

$P->deactivate_volume($sid, $scfg, $d);
$P->deactivate_volume($sid, $scfg, $d, 's1');
ok(!-e $path && !-e $spath, 'deactivate_volume unmaps both');

# The data was written back on unmap: visible to a fresh mapping.
my $dev = $P->map_volume($sid, $scfg, $d);
like($dev, qr{^/dev/ublkb\d+$}, "map_volume (host tools) gives $dev");
($rc, $out) = sh("sudo qemu-io -f raw -r -c 'read -P 0x5a 0 8M' '$dev'");
unlike($out, qr/verification failed|error/i, 'data persisted across unmap/map');
$P->unmap_volume($sid, $scfg, $d);
ok(!-e $path, 'unmap_volume');

# A mapping without its link (e.g. a failed earlier activation): the plugin
# reuses it instead of mapping twice, and free_image stops it.
my ($orphan) = `@{[join ' ', @PVE::Storage::Custom::OwfsPlugin::UBLK]} --meta $meta map $d 2>/dev/null` =~ m!(/dev/ublkb\d+)!;
ok($orphan && -b $orphan, "mapped behind the plugin's back: $orphan");
$P->activate_volume($sid, $scfg, $d);
is(readlink($path), $orphan, 'activation reuses the existing mapping');
unlink $path; # lose the link again
$P->volume_snapshot_delete($scfg, $sid, $d, 's1');
$P->free_image($sid, $scfg, $d);
ok(!-b $orphan || !grep({ /\Q$orphan\E\s/ } `@{[join ' ', @PVE::Storage::Custom::OwfsPlugin::UBLK]} list 2>/dev/null`), 'free_image stopped the unlinked mapping');
done_testing();
