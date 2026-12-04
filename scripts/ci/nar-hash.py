#!/usr/bin/env python3
"""Nix narHash of a GitHub source tarball, without Nix.

    scripts/ci/nar-hash.py <file.tar.gz>    -> sha256-<base64>

Nix's `github:` fetcher unpacks the tarball, drops the single top-level
directory and hashes the tree as a NAR (Nix ARchive). This builds the same
NAR straight from the tar stream: entries sorted by name (bytes), regular
files with an executable flag, symlinks with their target, and directories.
Used to write flake.lock on machines without Nix; `nix flake lock` produces
the same hashes and is the normal way when Nix is available.
"""
import base64
import hashlib
import struct
import sys
import tarfile


def nar_str(h, b):
    h.update(struct.pack("<Q", len(b)))
    h.update(b)
    h.update(b"\0" * ((8 - len(b) % 8) % 8))


def main(path):
    root = {}  # name -> dict (dir) | ("file", data, exec) | ("link", target)
    with tarfile.open(path, "r:*") as tar:
        members = tar.getmembers()
        tops = {m.name.split("/", 1)[0] for m in members}
        if len(tops) != 1:
            sys.exit(f"expected one top-level directory, got {sorted(tops)[:5]}")
        for m in members:
            parts = m.name.split("/")[1:]
            parts = [p for p in parts if p not in ("", ".")]
            if not parts:
                continue
            d = root
            for p in parts[:-1]:
                d = d.setdefault(p.encode(), {})
            name = parts[-1].encode()
            if m.isdir():
                d.setdefault(name, {})
            elif m.issym():
                d[name] = ("link", m.linkname.encode())
            elif m.isfile():
                d[name] = ("file", tar.extractfile(m).read(), bool(m.mode & 0o100))
            elif m.islnk():  # hard link: same contents as its target
                t = m.linkname.split("/")[1:]
                src = root
                for p in t:
                    src = src[p.encode()]
                d[name] = src
            # pax headers etc. are not tree entries

    h = hashlib.sha256()

    def node(n):
        nar_str(h, b"(")
        nar_str(h, b"type")
        if isinstance(n, dict):
            nar_str(h, b"directory")
            for k in sorted(n):
                nar_str(h, b"entry")
                nar_str(h, b"(")
                nar_str(h, b"name")
                nar_str(h, k)
                nar_str(h, b"node")
                node(n[k])
                nar_str(h, b")")
        elif n[0] == "link":
            nar_str(h, b"symlink")
            nar_str(h, b"target")
            nar_str(h, n[1])
        else:
            nar_str(h, b"regular")
            if n[2]:
                nar_str(h, b"executable")
                nar_str(h, b"")
            nar_str(h, b"contents")
            nar_str(h, n[1])
        nar_str(h, b")")

    nar_str(h, b"nix-archive-1")
    node(root)
    print("sha256-" + base64.b64encode(h.digest()).decode())


if __name__ == "__main__":
    main(sys.argv[1])
