#!/usr/bin/perl
# Newer plugin API parts against a real cluster: snapshot info, raw+size
# export/import round trip, resize semantics, containers, connection check.
#   OWFS_META=... prove -I t/lib -I . t/plugin-api.t
use strict;
use warnings;
use Test::More;
use File::Temp qw(tempfile);

use PVE::Storage;
use PVE::Storage::Custom::OwfsPlugin;

my $P = 'PVE::Storage::Custom::OwfsPlugin';
my $meta = $ENV{OWFS_META} or plan skip_all => 'set OWFS_META';
my $sid = 'owfs';

for my $layout ('stripes', 'segments') {
    my $scfg = { 'owfs-meta' => $meta, 'owfs-layout' => $layout };
    my $vmid = $layout eq 'stripes' ? 810 : 820;
    note("layout $layout");
    ok($P->check_connection($sid, $scfg), 'check_connection');
    ok($P->plugindata->{content}[0]{rootdir}, 'containers (rootdir) offered');

    my $d = $P->alloc_image($sid, $scfg, $vmid, 'raw', undef, 16 * 1024); # 16 MiB
    # Fill it through export/import's counterpart: import a known image.
    my ($fh, $file) = tempfile(UNLINK => 1);
    my $data = join('', map { chr(($_ * 7) % 251) } 0 .. (4 << 20) - 1) . ("\0" x (12 << 20));
    print $fh pack('Q<', length($data)), $data;
    close $fh;
    $P->free_image($sid, $scfg, $d);
    open(my $in, '<', $file) or die;
    my $volid = $P->volume_import($scfg, $sid, $in, "vm-$vmid-disk-0", 'raw+size', undef, undef, 0, 0);
    close $in;
    is($volid, "$sid:vm-$vmid-disk-0", 'volume_import created the volume');
    is($P->volume_size_info($scfg, $sid, "vm-$vmid-disk-0"), 16 << 20, 'with the header size');

    is_deeply([ $P->volume_export_formats($scfg, $sid, "vm-$vmid-disk-0", undef, undef, 0) ], ['raw+size'], 'export formats');
    is_deeply([ $P->volume_export_formats($scfg, $sid, "vm-$vmid-disk-0", undef, undef, 1) ], [], 'no with-snapshots export');
    $P->volume_snapshot($scfg, $sid, "vm-$vmid-disk-0", 'before');
    my $info = $P->volume_snapshot_info($scfg, $sid, "vm-$vmid-disk-0");
    ok($info->{before} && $info->{before}{id} == 1 && $info->{before}{timestamp} > 1_700_000_000, 'volume_snapshot_info');
    is($info->{before}{'virtual-size'}, 16 << 20, 'snapshot virtual-size');

    # Export the live volume and the snapshot; both match what went in.
    for my $snap (undef, 'before') {
        my ($oh, $ofile) = tempfile(UNLINK => 1);
        $P->volume_export($scfg, $sid, $oh, "vm-$vmid-disk-0", 'raw+size', $snap, undef, 0);
        close $oh;
        open(my $r, '<', $ofile) or die;
        local $/;
        my $got = <$r>;
        is(length($got), 8 + length($data), 'export length' . ($snap ? " (\@$snap)" : ''));
        is(unpack('Q<', substr($got, 0, 8)), length($data), 'export header');
        ok(substr($got, 8) eq $data, 'export contents round-trip' . ($snap ? " (\@$snap)" : ''));
    }
    # Import onto an existing name: refused unless renaming is allowed.
    open($in, '<', $file) or die;
    ok(!eval { $P->volume_import($scfg, $sid, $in, "vm-$vmid-disk-0", 'raw+size', undef, undef, 0, 0); 1 }, 'import refuses to overwrite');
    close $in;
    open($in, '<', $file) or die;
    my $renamed = $P->volume_import($scfg, $sid, $in, "vm-$vmid-disk-0", 'raw+size', undef, undef, 0, 1);
    close $in;
    is($renamed, "$sid:vm-$vmid-disk-1", 'import with allow_rename picks a free name');

    # Resize: offline grows; snapshot resize and online-without-ublk refused.
    $P->volume_resize($scfg, $sid, "vm-$vmid-disk-0", 32 << 20, 0);
    is($P->volume_size_info($scfg, $sid, "vm-$vmid-disk-0"), 32 << 20, 'offline resize');
    ok(!eval { $P->volume_resize($scfg, $sid, "vm-$vmid-disk-0", 64 << 20, 0, 'before'); 1 }, 'snapshot resize refused');
    ok(!eval { $P->volume_resize($scfg, $sid, "vm-$vmid-disk-0", 64 << 20, 1); 1 }, 'online resize refused in NBD mode');
    like($@, qr/owfs-attach ublk/, 'with a useful message');

    $P->volume_snapshot_delete($scfg, $sid, "vm-$vmid-disk-0", 'before');
    $P->free_image($sid, $scfg, $_) for ("vm-$vmid-disk-0", "vm-$vmid-disk-1");
}
done_testing();
