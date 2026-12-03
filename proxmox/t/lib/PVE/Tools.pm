package PVE::Tools;
# Test stand-in for the PVE::Tools functions OwfsPlugin uses, with the same
# calling conventions as the real ones.
use strict;
use warnings;
use IPC::Open3;
use Symbol 'gensym';
use File::Path ();
use base 'Exporter';
our @EXPORT_OK = qw(run_command file_get_contents file_set_contents mkdir_p);

sub run_command {
    my ($cmd, %param) = @_;
    my $err = gensym;
    my $pid = open3(my $in, my $out, $err, @$cmd);
    close $in;
    while (my $line = <$out>) {
        chomp $line;
        $param{outfunc}->($line) if $param{outfunc};
    }
    my $stderr = do { local $/; <$err> } // '';
    waitpid($pid, 0);
    if ($? != 0) {
        my $msg = $param{errmsg} // "command '@$cmd' failed";
        die "$msg: exit code " . ($? >> 8) . ($stderr ne '' ? " - $stderr" : "\n");
    }
    return 0;
}

sub file_get_contents { my ($f) = @_; open(my $fh, '<', $f) or die "$f: $!"; local $/; return <$fh>; }
sub file_set_contents { my ($f, $d) = @_; open(my $fh, '>', $f) or die "$f: $!"; print $fh $d; close $fh; }
sub mkdir_p { File::Path::make_path($_[0]); }
1;
