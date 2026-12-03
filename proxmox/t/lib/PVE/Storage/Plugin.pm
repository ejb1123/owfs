package PVE::Storage::Plugin;
# Test stand-in for the base class: find_free_diskname behaves like the real
# one (lists the VM's images, picks the first unused vm-<vmid>-disk-<n>).
use strict;
use warnings;

sub find_free_diskname {
    my ($class, $storeid, $scfg, $vmid, $fmt, $add_fmt_suffix) = @_;
    my %used = map { (split(/:/, $_->{volid}, 2))[1] => 1 } @{ $class->list_images($storeid, $scfg, $vmid) };
    for my $n (0 .. 999) {
        my $name = "vm-$vmid-disk-$n";
        return $name if !$used{$name};
    }
    die "unable to allocate a disk name for VM $vmid\n";
}
1;
