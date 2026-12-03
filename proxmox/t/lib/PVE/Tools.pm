package PVE::Tools;
# Test stand-in for the PVE::Tools functions OwfsPlugin uses, with the same
# calling conventions as the real ones.
use strict;
use warnings;
use IPC::Open3;
use Symbol 'gensym';
use File::Path ();
use base 'Exporter';
# Like Proxmox's own (taint-mode) tools: a clean PATH for exec.
BEGIN {
    $ENV{PATH} = '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin';
    delete @ENV{qw(IFS CDPATH ENV BASH_ENV)};
}
our @EXPORT_OK = qw(run_command file_get_contents file_set_contents);

sub run_command {
    my ($cmd, %param) = @_;
    # Like the real one: input => '<&FD' / output => '>&FD' redirect the
    # child's stdin/stdout to an open file descriptor.
    if (($param{input} // '') =~ /^<&(\d+)$/ || ($param{output} // '') =~ /^>&(\d+)$/) {
        my $pid = fork() // die "fork: $!";
        if (!$pid) {
            if (($param{input} // '') =~ /^<&(\d+)$/) { open(STDIN, '<&=', $1) or die "stdin: $!"; }
            if (($param{output} // '') =~ /^>&(\d+)$/) { open(STDOUT, '>&=', $1) or die "stdout: $!"; }
            exec(@$cmd) or die "exec: $!";
        }
        waitpid($pid, 0);
        if ($? != 0) {
            my $msg = $param{errmsg} // "command '@$cmd' failed";
            die "$msg: exit code " . ($? >> 8) . "\n";
        }
        return 0;
    }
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
1;
