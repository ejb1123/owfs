/*
 * libowfs_gw: C interface to owfs files for C front ends (the Samba VFS
 * module vfs_owfs). Inode based; every call that acts for a user takes an
 * owfs_gw_caller. Functions return 0 (or a count) on success and -errno on
 * failure. Thread-safe.
 *
 * Copyright 2026 the owfs authors. SPDX-License-Identifier: MIT OR Apache-2.0
 */
#ifndef OWFS_GW_H
#define OWFS_GW_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

struct owfs_gw;

struct owfs_gw_caller {
	uint32_t uid;
	uint32_t gid;
	uint32_t ngroups;
	const uint32_t *groups;
};

struct owfs_gw_attr {
	uint64_t ino;
	uint64_t generation;
	uint64_t size;
	uint64_t used;
	uint64_t change;
	uint64_t fsid;
	uint32_t mode; /* S_IFMT type bits | permission bits */
	uint32_t nlink;
	uint32_t uid;
	uint32_t gid;
	uint32_t rdev_major;
	uint32_t rdev_minor;
	int64_t atime_ns;
	int64_t mtime_ns;
	int64_t ctime_ns;
	int64_t btime_ns;
};

#define OWFS_GW_SET_MODE (1u << 0)
#define OWFS_GW_SET_UID (1u << 1)
#define OWFS_GW_SET_GID (1u << 2)
#define OWFS_GW_SET_SIZE (1u << 3)
#define OWFS_GW_SET_ATIME (1u << 4)
#define OWFS_GW_SET_MTIME (1u << 5)
#define OWFS_GW_SET_ATIME_NOW (1u << 6)
#define OWFS_GW_SET_MTIME_NOW (1u << 7)

struct owfs_gw_setattr {
	uint32_t mask;
	uint32_t mode;
	uint32_t uid;
	uint32_t gid;
	uint64_t size;
	int64_t atime_ns;
	int64_t mtime_ns;
};

struct owfs_gw_dirent {
	uint64_t ino;
	uint64_t cookie; /* pass back to continue after this entry */
	uint32_t type;   /* DT_REG, DT_DIR, ... */
	char name[256];
};

struct owfs_gw_statfs {
	uint64_t total_bytes;
	uint64_t free_bytes;
	uint64_t avail_bytes;
	uint64_t total_files;
	uint64_t free_files;
	uint64_t avail_files;
	uint32_t block_size;
	uint32_t name_max;
};

#define OWFS_GW_LOCK_READ 0
#define OWFS_GW_LOCK_WRITE 1

/* A conflicting lock (when one is reported). */
struct owfs_gw_lock {
	uint32_t type;
	uint64_t start;
	uint64_t len; /* 0 = to the end */
	uint32_t owner_len;
	uint8_t owner[64];
};

/* access() bits, same as NFSv3 ACCESS3_*. */
#define OWFS_GW_ACCESS_READ 0x01
#define OWFS_GW_ACCESS_LOOKUP 0x02
#define OWFS_GW_ACCESS_MODIFY 0x04
#define OWFS_GW_ACCESS_EXTEND 0x08
#define OWFS_GW_ACCESS_DELETE 0x10
#define OWFS_GW_ACCESS_EXECUTE 0x20

#define OWFS_GW_XATTR_EITHER 0
#define OWFS_GW_XATTR_CREATE 1
#define OWFS_GW_XATTR_REPLACE 2

/* spec: "mem" (in-memory, testing) or "owfs:<meta url>" (cluster).
 * On failure returns NULL and writes a message into err. */
struct owfs_gw *owfs_gw_mount(const char *spec, char *err, size_t errlen);
void owfs_gw_unmount(struct owfs_gw *gw);
uint64_t owfs_gw_root(struct owfs_gw *gw);

int owfs_gw_getattr(struct owfs_gw *gw, uint64_t ino, struct owfs_gw_attr *out);
int owfs_gw_lookup(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name,
		   struct owfs_gw_attr *out);
/* Walk an absolute or relative ("a/b") path from `start`; the last
 * component is not followed if it is a symlink. */
int owfs_gw_walk(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t start, const char *path,
		 struct owfs_gw_attr *out);
int owfs_gw_setattr(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino,
		    const struct owfs_gw_setattr *set, struct owfs_gw_attr *out);
/* Returns the granted subset of mask. */
int owfs_gw_access(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, uint32_t mask);

int64_t owfs_gw_read(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, uint64_t off, void *buf,
		     size_t len);
/* stable: 0 = may be buffered until owfs_gw_commit, 2 = durable on return. */
int64_t owfs_gw_write(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, uint64_t off,
		      const void *buf, size_t len, int stable);
int owfs_gw_commit(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino);

/* Returns 1 if created, 0 if an existing file was returned (excl = 0). */
int owfs_gw_create(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name,
		   uint32_t mode, int excl, struct owfs_gw_attr *out);
int owfs_gw_mkdir(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name,
		  uint32_t mode, struct owfs_gw_attr *out);
int owfs_gw_symlink(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name,
		    const char *target, struct owfs_gw_attr *out);
/* type: S_IFIFO, S_IFSOCK, S_IFCHR or S_IFBLK. */
int owfs_gw_mknod(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name,
		  uint32_t type, uint32_t mode, uint32_t major, uint32_t minor, struct owfs_gw_attr *out);
/* Returns the target length (not NUL-terminated; truncated to len). */
int64_t owfs_gw_readlink(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, char *buf, size_t len);
int owfs_gw_link(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, uint64_t dir, const char *name);
int owfs_gw_unlink(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name);
int owfs_gw_rmdir(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, const char *name);
int owfs_gw_rename(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t from_dir, const char *from,
		   uint64_t to_dir, const char *to);
/* Up to max entries after cookie (0 = start); "." and ".." are not
 * returned. Returns the count; *eof set when the directory is done. */
int owfs_gw_readdir(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t dir, uint64_t cookie,
		    struct owfs_gw_dirent *ents, uint32_t max, int *eof);
int owfs_gw_statfs(struct owfs_gw *gw, uint64_t ino, struct owfs_gw_statfs *out);

/* Keep an inode alive while open (survives unlink until close). */
int owfs_gw_open(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, uint32_t access_mask);
int owfs_gw_release(struct owfs_gw *gw, uint64_t ino);

/* len == 0: return the value's size. */
int64_t owfs_gw_getxattr(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, const char *name,
			 void *buf, size_t len);
int owfs_gw_setxattr(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, const char *name,
		     const void *value, size_t len, int flag);
/* NUL-separated names; len == 0: return the size needed. */
int64_t owfs_gw_listxattr(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, char *buf, size_t len);
int owfs_gw_removexattr(struct owfs_gw *gw, const struct owfs_gw_caller *c, uint64_t ino, const char *name);

/* Byte-range locks (POSIX semantics per owner). client/owner identify the
 * holder. lock: -EAGAIN on conflict (conflict filled if not NULL).
 * testlock: 0 = free, 1 = conflict (filled). */
int owfs_gw_lock(struct owfs_gw *gw, uint64_t ino, const void *client, size_t client_len, const void *owner,
		 size_t owner_len, uint32_t type, uint64_t start, uint64_t len, struct owfs_gw_lock *conflict);
int owfs_gw_testlock(struct owfs_gw *gw, uint64_t ino, const void *client, size_t client_len, const void *owner,
		     size_t owner_len, uint32_t type, uint64_t start, uint64_t len, struct owfs_gw_lock *conflict);
int owfs_gw_unlock(struct owfs_gw *gw, uint64_t ino, const void *client, size_t client_len, const void *owner,
		   size_t owner_len, uint64_t start, uint64_t len);

#ifdef __cplusplus
}
#endif
#endif
