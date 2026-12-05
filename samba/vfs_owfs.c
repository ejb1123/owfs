/*
 * vfs_owfs: Samba VFS module serving owfs files directly through
 * libowfs_gw (no FUSE, no kernel client in between).
 *
 * Structure follows Samba's vfs_ceph_new.c (handle-based backend, file
 * handles kept as fsp extensions, a per-connection current directory).
 *
 * Copyright (C) 2026 the owfs authors
 *
 * This file is a separate Samba module and is licensed under the GPL
 * version 3 or later (Samba's licence), unlike the rest of owfs
 * (MIT OR Apache-2.0). It talks to owfs only through the C ABI in
 * crates/owfs-capi/include/owfs_gw.h.
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 * smb.conf:
 *
 *   [share]
 *     path = /some/dir/in/owfs
 *     vfs objects = owfs
 *     owfs:backend = owfs:http://meta:7000   (or "mem" for testing)
 *     kernel share modes = no
 *     kernel oplocks = no
 *     posix locking = yes
 *     store dos attributes = yes
 */

#include "includes.h"
#include "smbd/smbd.h"
#include "system/filesys.h"
#include <dirent.h>
#include <sys/statvfs.h>
#include <sys/sysmacros.h>
#include "modules/posixacl_xattr.h"
#include "lib/util/tevent_unix.h"
#include "owfs_gw.h"

#undef DBGC_CLASS
#define DBGC_CLASS DBGC_VFS

#define OWFS_DIRBATCH 128
#define OWFS_MAX_HOPS 40

/* One libowfs_gw instance per smbd process and backend spec. */
static struct owfs_mount_cache {
	char *spec;
	struct owfs_gw *gw;
	int refs;
} owfs_cache;

struct vfs_owfs_config {
	struct owfs_gw *gw;
	uint64_t cwd_ino;
	char *cwd;
	int next_fd;
};

struct vfs_owfs_fh {
	struct vfs_owfs_config *config;
	struct files_struct *fsp;
	uint64_t ino;
	bool opened; /* owfs_gw_open done: release on close */
	int fd;
	int o_flags;
	off_t pos;
	/* directory stream */
	struct owfs_gw_dirent *ents;
	uint32_t nents;
	uint32_t next;
	uint64_t cookie;
	int eof;
	int dots; /* "." and ".." still to return: 2, 1, 0 */
	uint64_t parent_ino;
	struct dirent de;
};

static int status_code(int ret)
{
	if (ret < 0) {
		errno = -ret;
		return -1;
	}
	return ret;
}

static ssize_t lstatus_code(int64_t ret)
{
	if (ret < 0) {
		errno = (int)-ret;
		return -1;
	}
	return (ssize_t)ret;
}

static void owfs_caller(struct vfs_handle_struct *handle, struct owfs_gw_caller *c)
{
	const struct security_unix_token *tok = get_current_utok(handle->conn);

	c->uid = tok->uid;
	c->gid = tok->gid;
	c->ngroups = tok->ngroups;
	c->groups = (const uint32_t *)tok->groups;
}

static void owfs_to_stat(SMB_STRUCT_STAT *st, const struct owfs_gw_attr *a)
{
	ZERO_STRUCTP(st);
	st->st_ex_dev = (dev_t)a->fsid;
	st->st_ex_rdev = makedev(a->rdev_major, a->rdev_minor);
	st->st_ex_ino = a->ino;
	st->st_ex_mode = a->mode;
	st->st_ex_uid = a->uid;
	st->st_ex_gid = a->gid;
	st->st_ex_size = a->size;
	st->st_ex_nlink = a->nlink;
	st->st_ex_atime.tv_sec = a->atime_ns / 1000000000;
	st->st_ex_atime.tv_nsec = a->atime_ns % 1000000000;
	st->st_ex_mtime.tv_sec = a->mtime_ns / 1000000000;
	st->st_ex_mtime.tv_nsec = a->mtime_ns % 1000000000;
	st->st_ex_ctime.tv_sec = a->ctime_ns / 1000000000;
	st->st_ex_ctime.tv_nsec = a->ctime_ns % 1000000000;
	st->st_ex_btime.tv_sec = a->btime_ns / 1000000000;
	st->st_ex_btime.tv_nsec = a->btime_ns % 1000000000;
	st->st_ex_blksize = 4096;
	st->st_ex_blocks = (a->used + 511) / 512;
}

/* ------------------------------------------------------------------ */
/* Paths                                                              */

/*
 * Resolve `path` (absolute, or relative to `start`). With `follow`, a
 * symlink at the end is followed too (symlinks in the middle always are).
 */
static int owfs_resolve(struct vfs_handle_struct *handle,
			struct vfs_owfs_config *config,
			uint64_t start,
			const char *path,
			bool follow,
			struct owfs_gw_attr *out)
{
	struct owfs_gw_caller c;
	TALLOC_CTX *frame = talloc_stackframe();
	char *cur = talloc_strdup(frame, path);
	uint64_t base = start;
	int hops = 0;
	int ret;

	owfs_caller(handle, &c);
	for (;;) {
		ret = owfs_gw_walk(config->gw, &c, base, cur, out);
		if (ret != 0 || !follow || !S_ISLNK(out->mode)) {
			break;
		}
		if (++hops > OWFS_MAX_HOPS) {
			ret = -ELOOP;
			break;
		}
		{
			char target[4097];
			int64_t n = owfs_gw_readlink(config->gw, &c, out->ino, target, sizeof(target) - 1);
			char *slash = NULL;

			if (n < 0) {
				ret = (int)n;
				break;
			}
			target[n] = '\0';
			if (target[0] == '/') {
				cur = talloc_strdup(frame, target);
				continue;
			}
			/* relative: replace the last component of cur */
			slash = strrchr(cur, '/');
			if (slash == NULL) {
				cur = talloc_strdup(frame, target);
			} else {
				*slash = '\0';
				cur = talloc_asprintf(frame, "%s/%s", cur[0] ? cur : "", target);
			}
		}
	}
	TALLOC_FREE(frame);
	return ret;
}

/* Split "a/b/c" into the directory part's inode (relative to dir) and "c". */
static int owfs_parent(struct vfs_handle_struct *handle,
		       struct vfs_owfs_config *config,
		       uint64_t dir,
		       const char *name,
		       uint64_t *pdir,
		       const char **leaf)
{
	const char *slash = strrchr(name, '/');
	struct owfs_gw_attr a;
	char *head = NULL;
	int ret;

	if (slash == NULL) {
		*pdir = dir;
		*leaf = name;
		return 0;
	}
	*leaf = slash + 1;
	if (slash == name) {
		*pdir = owfs_gw_root(config->gw);
		return 0;
	}
	head = talloc_strndup(talloc_tos(), name, slash - name);
	if (head == NULL) {
		return -ENOMEM;
	}
	ret = owfs_resolve(handle, config, dir, head, true, &a);
	TALLOC_FREE(head);
	if (ret != 0) {
		return ret;
	}
	if (!S_ISDIR(a.mode)) {
		return -ENOTDIR;
	}
	*pdir = a.ino;
	return 0;
}

/* ------------------------------------------------------------------ */
/* Connection                                                         */

static int vfs_owfs_config_destructor(struct vfs_owfs_config *config)
{
	if (owfs_cache.gw != NULL && --owfs_cache.refs == 0) {
		owfs_gw_unmount(owfs_cache.gw);
		owfs_cache.gw = NULL;
		TALLOC_FREE(owfs_cache.spec);
	}
	return 0;
}

static void vfs_owfs_free_config(void **data)
{
	TALLOC_FREE(*data);
}

static int vfs_owfs_connect(struct vfs_handle_struct *handle, const char *service, const char *user)
{
	int snum = SNUM(handle->conn);
	const char *spec = lp_parm_const_string(snum, "owfs", "backend", "mem");
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_attr a;
	char err[256] = "";
	int ret;

	if (owfs_cache.gw != NULL && strcmp(owfs_cache.spec, spec) != 0) {
		DBG_ERR("[owfs] one backend per smbd process: have %s, share wants %s\n", owfs_cache.spec, spec);
		errno = EINVAL;
		return -1;
	}
	if (owfs_cache.gw == NULL) {
		owfs_cache.gw = owfs_gw_mount(spec, err, sizeof(err));
		if (owfs_cache.gw == NULL) {
			DBG_ERR("[owfs] can't open backend %s: %s\n", spec, err);
			errno = EIO;
			return -1;
		}
		owfs_cache.spec = talloc_strdup(NULL, spec);
		owfs_cache.refs = 0;
	}
	owfs_cache.refs++;

	config = talloc_zero(handle->conn, struct vfs_owfs_config);
	if (config == NULL) {
		owfs_cache.refs--;
		errno = ENOMEM;
		return -1;
	}
	talloc_set_destructor(config, vfs_owfs_config_destructor);
	config->gw = owfs_cache.gw;
	config->next_fd = 1000;
	config->cwd_ino = owfs_gw_root(config->gw);
	config->cwd = talloc_strdup(config, "/");

	/* The share path must exist in owfs. */
	ret = owfs_resolve(handle, config, config->cwd_ino, handle->conn->connectpath, true, &a);
	if (ret != 0 || !S_ISDIR(a.mode)) {
		DBG_ERR("[owfs] share path %s: %s\n", handle->conn->connectpath,
			ret != 0 ? strerror(-ret) : "not a directory");
		TALLOC_FREE(config);
		errno = ret != 0 ? -ret : ENOTDIR;
		return -1;
	}
	SMB_VFS_HANDLE_SET_DATA(handle, config, vfs_owfs_free_config, struct vfs_owfs_config, return -1);

	/* No async getxattrat: compute DOS modes synchronously. */
	lp_do_parameter(snum, "smbd async dosmode", "false");
	DBG_INFO("[owfs] connected share %s (%s) backend %s\n", service, handle->conn->connectpath, spec);
	return 0;
}

static void vfs_owfs_disconnect(struct vfs_handle_struct *handle)
{
	struct vfs_owfs_config *config = NULL;

	SMB_VFS_HANDLE_GET_DATA(handle, config, struct vfs_owfs_config, return);
	SMB_VFS_HANDLE_FREE_DATA(handle);
}

/* ------------------------------------------------------------------ */
/* File handles                                                       */

static void vfs_owfs_fh_destroy(void *p)
{
	struct vfs_owfs_fh *fh = (struct vfs_owfs_fh *)p;

	if (fh->opened) {
		owfs_gw_release(fh->config->gw, fh->ino);
		fh->opened = false;
	}
	TALLOC_FREE(fh->ents);
}

static struct vfs_owfs_fh *owfs_fh(struct vfs_handle_struct *handle, const struct files_struct *fsp)
{
	return (struct vfs_owfs_fh *)VFS_FETCH_FSP_EXTENSION(handle, fsp);
}

/* The directory an *at() call is relative to. */
static int owfs_dir_of(struct vfs_handle_struct *handle,
		       struct vfs_owfs_config *config,
		       const struct files_struct *dirfsp,
		       uint64_t *ino)
{
	struct vfs_owfs_fh *fh = NULL;
	struct owfs_gw_attr a;
	int ret;

	if (dirfsp == NULL) {
		*ino = config->cwd_ino;
		return 0;
	}
	fh = owfs_fh(handle, dirfsp);
	if (fh != NULL) {
		*ino = fh->ino;
		return 0;
	}
	if (fsp_get_pathref_fd(dirfsp) == AT_FDCWD) {
		*ino = config->cwd_ino;
		return 0;
	}
	ret = owfs_resolve(handle, config, config->cwd_ino, dirfsp->fsp_name->base_name, true, &a);
	if (ret != 0) {
		return ret;
	}
	*ino = a.ino;
	return 0;
}

#define GET_CONFIG(handle, config, fail)                                                                  \
	SMB_VFS_HANDLE_GET_DATA(handle, config, struct vfs_owfs_config, fail)

/* ------------------------------------------------------------------ */
/* Disk operations                                                    */

static uint64_t vfs_owfs_disk_free(struct vfs_handle_struct *handle,
				   const struct smb_filename *smb_fname,
				   uint64_t *bsize,
				   uint64_t *dfree,
				   uint64_t *dsize)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_statfs s;
	int ret;

	GET_CONFIG(handle, config, return (uint64_t)-1);
	ret = owfs_gw_statfs(config->gw, config->cwd_ino, &s);
	if (ret != 0) {
		errno = -ret;
		return (uint64_t)-1;
	}
	*bsize = s.block_size;
	*dfree = s.avail_bytes / s.block_size;
	*dsize = s.total_bytes / s.block_size;
	return *dfree;
}

static int vfs_owfs_statvfs(struct vfs_handle_struct *handle,
			    const struct smb_filename *smb_fname,
			    struct vfs_statvfs_struct *st)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_statfs s;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_gw_statfs(config->gw, config->cwd_ino, &s);
	if (ret != 0) {
		return status_code(ret);
	}
	ZERO_STRUCTP(st);
	st->OptimalTransferSize = 1 << 20;
	st->BlockSize = s.block_size;
	st->TotalBlocks = s.total_bytes / s.block_size;
	st->BlocksAvail = s.free_bytes / s.block_size;
	st->UserBlocksAvail = s.avail_bytes / s.block_size;
	st->TotalFileNodes = s.total_files;
	st->FreeFileNodes = s.free_files;
	st->FsIdentifier = 0x6f776673; /* "owfs" */
	st->FsCapabilities = FILE_CASE_SENSITIVE_SEARCH | FILE_CASE_PRESERVED_NAMES | FILE_SUPPORTS_SPARSE_FILES;
	return 0;
}

static uint32_t vfs_owfs_fs_capabilities(struct vfs_handle_struct *handle, enum timestamp_set_resolution *p_ts_res)
{
	*p_ts_res = TIMESTAMP_SET_NT_OR_BETTER;
	return FILE_CASE_SENSITIVE_SEARCH | FILE_CASE_PRESERVED_NAMES | FILE_SUPPORTS_SPARSE_FILES;
}

/* ------------------------------------------------------------------ */
/* Directories                                                        */

static DIR *vfs_owfs_fdopendir(struct vfs_handle_struct *handle, files_struct *fsp, const char *mask, uint32_t attr)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;
	struct owfs_gw_attr a;
	int ret;

	if (fh == NULL) {
		errno = EBADF;
		return NULL;
	}
	owfs_caller(handle, &c);
	ret = owfs_gw_lookup(fh->config->gw, &c, fh->ino, "..", &a);
	fh->parent_ino = ret == 0 ? a.ino : fh->ino;
	TALLOC_FREE(fh->ents);
	fh->ents = talloc_zero_array(fsp, struct owfs_gw_dirent, OWFS_DIRBATCH);
	if (fh->ents == NULL) {
		errno = ENOMEM;
		return NULL;
	}
	fh->nents = fh->next = 0;
	fh->cookie = 0;
	fh->eof = 0;
	fh->dots = 2;
	return (DIR *)fh;
}

static struct dirent *vfs_owfs_readdir(struct vfs_handle_struct *handle, struct files_struct *dirfsp, DIR *dirp)
{
	struct vfs_owfs_fh *fh = (struct vfs_owfs_fh *)dirp;
	struct owfs_gw_caller c;
	struct owfs_gw_dirent *e = NULL;
	int n;

	if (fh->dots > 0) {
		ZERO_STRUCT(fh->de);
		fh->de.d_ino = fh->dots == 2 ? fh->ino : fh->parent_ino;
		fh->de.d_type = DT_DIR;
		strlcpy(fh->de.d_name, fh->dots == 2 ? "." : "..", sizeof(fh->de.d_name));
		fh->dots--;
		return &fh->de;
	}
	if (fh->next >= fh->nents) {
		if (fh->eof) {
			return NULL;
		}
		owfs_caller(handle, &c);
		n = owfs_gw_readdir(fh->config->gw, &c, fh->ino, fh->cookie, fh->ents, OWFS_DIRBATCH, &fh->eof);
		if (n < 0) {
			errno = -n;
			return NULL;
		}
		fh->nents = n;
		fh->next = 0;
		if (n == 0) {
			fh->eof = 1;
			return NULL;
		}
	}
	e = &fh->ents[fh->next++];
	fh->cookie = e->cookie;
	ZERO_STRUCT(fh->de);
	fh->de.d_ino = e->ino;
	fh->de.d_type = e->type;
	strlcpy(fh->de.d_name, e->name, sizeof(fh->de.d_name));
	return &fh->de;
}

static void vfs_owfs_rewinddir(struct vfs_handle_struct *handle, DIR *dirp)
{
	struct vfs_owfs_fh *fh = (struct vfs_owfs_fh *)dirp;

	fh->nents = fh->next = 0;
	fh->cookie = 0;
	fh->eof = 0;
	fh->dots = 2;
}

static int vfs_owfs_closedir(struct vfs_handle_struct *handle, DIR *dirp)
{
	struct vfs_owfs_fh *fh = (struct vfs_owfs_fh *)dirp;
	struct files_struct *fsp = fh->fsp;

	/* closedir ends the fsp's handle (like close()). */
	VFS_REMOVE_FSP_EXTENSION(handle, fsp);
	return 0;
}

static int vfs_owfs_mkdirat(struct vfs_handle_struct *handle,
			    struct files_struct *dirfsp,
			    const struct smb_filename *smb_fname,
			    mode_t mode)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	uint64_t dir;
	const char *leaf = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret == 0) {
		ret = owfs_parent(handle, config, dir, smb_fname->base_name, &dir, &leaf);
	}
	if (ret == 0) {
		owfs_caller(handle, &c);
		ret = owfs_gw_mkdir(config->gw, &c, dir, leaf, mode & 07777, NULL);
	}
	return status_code(ret);
}

/* ------------------------------------------------------------------ */
/* Files                                                              */

static int vfs_owfs_openat(struct vfs_handle_struct *handle,
			   const struct files_struct *dirfsp,
			   const struct smb_filename *smb_fname,
			   files_struct *fsp,
			   const struct vfs_open_how *how)
{
	struct vfs_owfs_config *config = NULL;
	struct vfs_owfs_fh *fh = NULL;
	struct owfs_gw_caller c;
	struct owfs_gw_attr a;
	uint64_t dir;
	const char *leaf = NULL;
	int flags = how->flags;
	bool pathref = fsp->fsp_flags.is_pathref;
	int ret;

	GET_CONFIG(handle, config, return -1);
	if ((how->resolve & ~VFS_OPEN_HOW_WITH_BACKUP_INTENT) != 0) {
		errno = ENOSYS;
		return -1;
	}
	if (smb_fname->stream_name != NULL) {
		errno = ENOENT;
		return -1;
	}
	owfs_caller(handle, &c);
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret != 0) {
		return status_code(ret);
	}
	if (flags & O_CREAT) {
		ret = owfs_parent(handle, config, dir, smb_fname->base_name, &dir, &leaf);
		if (ret != 0) {
			return status_code(ret);
		}
		ret = owfs_gw_create(config->gw, &c, dir, leaf, how->mode & 07777, (flags & O_EXCL) != 0, &a);
		if (ret < 0) {
			return status_code(ret);
		}
		if (ret == 0 && (flags & O_TRUNC) && a.size != 0) {
			struct owfs_gw_setattr s = {.mask = OWFS_GW_SET_SIZE, .size = 0};
			ret = owfs_gw_setattr(config->gw, &c, a.ino, &s, &a);
			if (ret != 0) {
				return status_code(ret);
			}
		}
	} else {
		bool follow = !(flags & O_NOFOLLOW);
		const char *name = smb_fname->base_name;

		if (name[0] == '\0' || strcmp(name, ".") == 0) {
			ret = owfs_gw_getattr(config->gw, dir, &a);
		} else {
			ret = owfs_resolve(handle, config, dir, name, follow, &a);
		}
		if (ret != 0) {
			return status_code(ret);
		}
		if (S_ISLNK(a.mode) && !pathref) {
			errno = ELOOP; /* O_NOFOLLOW on a symlink */
			return -1;
		}
		if ((flags & O_DIRECTORY) && !S_ISDIR(a.mode)) {
			errno = ENOTDIR;
			return -1;
		}
		if (!pathref && S_ISDIR(a.mode) && (flags & O_ACCMODE) != O_RDONLY) {
			errno = EISDIR;
			return -1;
		}
		if (!pathref && (flags & O_TRUNC) && S_ISREG(a.mode) && a.size != 0) {
			struct owfs_gw_setattr s = {.mask = OWFS_GW_SET_SIZE, .size = 0};
			ret = owfs_gw_setattr(config->gw, &c, a.ino, &s, &a);
			if (ret != 0) {
				return status_code(ret);
			}
		}
	}
	fh = VFS_ADD_FSP_EXTENSION(handle, fsp, struct vfs_owfs_fh, vfs_owfs_fh_destroy);
	if (fh == NULL) {
		errno = ENOMEM;
		return -1;
	}
	fh->config = config;
	fh->fsp = fsp;
	fh->ino = a.ino;
	fh->o_flags = flags;
	fh->fd = config->next_fd++;
	if (config->next_fd > 1000000) {
		config->next_fd = 1000;
	}
	if (!pathref && !S_ISLNK(a.mode)) {
		uint32_t mask = 0;
		int acc = flags & O_ACCMODE;

		if (acc == O_RDONLY || acc == O_RDWR) {
			mask |= OWFS_GW_ACCESS_READ;
		}
		if (acc == O_WRONLY || acc == O_RDWR) {
			mask |= OWFS_GW_ACCESS_MODIFY;
		}
		if (S_ISDIR(a.mode)) {
			mask = OWFS_GW_ACCESS_READ;
		}
		ret = owfs_gw_open(config->gw, &c, a.ino, mask);
		if (ret != 0) {
			VFS_REMOVE_FSP_EXTENSION(handle, fsp);
			return status_code(ret);
		}
		fh->opened = true;
	}
	fsp->fsp_flags.have_proc_fds = false;
	return fh->fd;
}

static int vfs_owfs_close(struct vfs_handle_struct *handle, files_struct *fsp)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	VFS_REMOVE_FSP_EXTENSION(handle, fsp);
	return 0;
}

static ssize_t vfs_owfs_pread(struct vfs_handle_struct *handle, files_struct *fsp, void *data, size_t n, off_t off)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	return lstatus_code(owfs_gw_read(fh->config->gw, &c, fh->ino, off, data, n));
}

static ssize_t vfs_owfs_pwrite(struct vfs_handle_struct *handle, files_struct *fsp, const void *data, size_t n, off_t off)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	return lstatus_code(owfs_gw_write(fh->config->gw, &c, fh->ino, off, data, n, 0));
}

/* Async I/O: libowfs_gw calls block, so these complete synchronously. */
struct vfs_owfs_aio_state {
	ssize_t ret;
	struct vfs_aio_state vfs_aio_state;
};

static struct tevent_req *vfs_owfs_pread_send(struct vfs_handle_struct *handle,
					      TALLOC_CTX *mem_ctx,
					      struct tevent_context *ev,
					      struct files_struct *fsp,
					      void *data,
					      size_t n,
					      off_t off)
{
	struct tevent_req *req = NULL;
	struct vfs_owfs_aio_state *state = NULL;

	req = tevent_req_create(mem_ctx, &state, struct vfs_owfs_aio_state);
	if (req == NULL) {
		return NULL;
	}
	state->ret = vfs_owfs_pread(handle, fsp, data, n, off);
	if (state->ret < 0) {
		state->vfs_aio_state.error = errno;
	}
	tevent_req_done(req);
	return tevent_req_post(req, ev);
}

static ssize_t vfs_owfs_aio_recv(struct tevent_req *req, struct vfs_aio_state *vfs_aio_state)
{
	struct vfs_owfs_aio_state *state = tevent_req_data(req, struct vfs_owfs_aio_state);
	ssize_t ret = state->ret;

	*vfs_aio_state = state->vfs_aio_state;
	tevent_req_received(req);
	return ret;
}

static struct tevent_req *vfs_owfs_pwrite_send(struct vfs_handle_struct *handle,
					       TALLOC_CTX *mem_ctx,
					       struct tevent_context *ev,
					       struct files_struct *fsp,
					       const void *data,
					       size_t n,
					       off_t off)
{
	struct tevent_req *req = NULL;
	struct vfs_owfs_aio_state *state = NULL;

	req = tevent_req_create(mem_ctx, &state, struct vfs_owfs_aio_state);
	if (req == NULL) {
		return NULL;
	}
	state->ret = vfs_owfs_pwrite(handle, fsp, data, n, off);
	if (state->ret < 0) {
		state->vfs_aio_state.error = errno;
	}
	tevent_req_done(req);
	return tevent_req_post(req, ev);
}

static struct tevent_req *vfs_owfs_fsync_send(struct vfs_handle_struct *handle,
					      TALLOC_CTX *mem_ctx,
					      struct tevent_context *ev,
					      struct files_struct *fsp)
{
	struct tevent_req *req = NULL;
	struct vfs_owfs_aio_state *state = NULL;
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;
	int ret;

	req = tevent_req_create(mem_ctx, &state, struct vfs_owfs_aio_state);
	if (req == NULL) {
		return NULL;
	}
	if (fh == NULL) {
		state->ret = -1;
		state->vfs_aio_state.error = EBADF;
	} else {
		owfs_caller(handle, &c);
		ret = owfs_gw_commit(fh->config->gw, &c, fh->ino);
		state->ret = ret < 0 ? -1 : 0;
		state->vfs_aio_state.error = ret < 0 ? -ret : 0;
	}
	tevent_req_done(req);
	return tevent_req_post(req, ev);
}

static int vfs_owfs_fsync_recv(struct tevent_req *req, struct vfs_aio_state *vfs_aio_state)
{
	return (int)vfs_owfs_aio_recv(req, vfs_aio_state);
}

static off_t vfs_owfs_lseek(struct vfs_handle_struct *handle, files_struct *fsp, off_t off, int whence)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_attr a;
	int ret;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	switch (whence) {
	case SEEK_SET:
		fh->pos = off;
		break;
	case SEEK_CUR:
		fh->pos += off;
		break;
	case SEEK_END:
		ret = owfs_gw_getattr(fh->config->gw, fh->ino, &a);
		if (ret != 0) {
			return status_code(ret);
		}
		fh->pos = (off_t)a.size + off;
		break;
	default:
		errno = EINVAL;
		return -1;
	}
	return fh->pos;
}

static ssize_t vfs_owfs_sendfile(struct vfs_handle_struct *handle,
				 int tofd,
				 files_struct *fromfsp,
				 const DATA_BLOB *hdr,
				 off_t offset,
				 size_t n)
{
	errno = ENOTSUP;
	return -1;
}

static ssize_t vfs_owfs_recvfile(struct vfs_handle_struct *handle, int fromfd, files_struct *tofsp, off_t offset, size_t n)
{
	errno = ENOTSUP;
	return -1;
}

static int vfs_owfs_renameat(struct vfs_handle_struct *handle,
			     files_struct *srcfsp,
			     const struct smb_filename *src,
			     files_struct *dstfsp,
			     const struct smb_filename *dst,
			     const struct vfs_rename_how *how)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	uint64_t sdir, ddir;
	const char *sleaf = NULL, *dleaf = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	if (src->stream_name != NULL || dst->stream_name != NULL) {
		errno = ENOENT;
		return -1;
	}
	if (how->flags != 0) {
		errno = EINVAL;
		return -1;
	}
	ret = owfs_dir_of(handle, config, srcfsp, &sdir);
	if (ret == 0) {
		ret = owfs_parent(handle, config, sdir, src->base_name, &sdir, &sleaf);
	}
	if (ret == 0) {
		ret = owfs_dir_of(handle, config, dstfsp, &ddir);
	}
	if (ret == 0) {
		ret = owfs_parent(handle, config, ddir, dst->base_name, &ddir, &dleaf);
	}
	if (ret == 0) {
		owfs_caller(handle, &c);
		ret = owfs_gw_rename(config->gw, &c, sdir, sleaf, ddir, dleaf);
	}
	return status_code(ret);
}

/* ------------------------------------------------------------------ */
/* Attributes                                                         */

static int vfs_owfs_stat_path(struct vfs_handle_struct *handle, struct smb_filename *smb_fname, bool follow)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_attr a;
	int ret;

	GET_CONFIG(handle, config, return -1);
	if (smb_fname->stream_name != NULL) {
		errno = ENOENT;
		return -1;
	}
	ret = owfs_resolve(handle, config, config->cwd_ino, smb_fname->base_name, follow, &a);
	if (ret != 0) {
		return status_code(ret);
	}
	owfs_to_stat(&smb_fname->st, &a);
	return 0;
}

static int vfs_owfs_stat(struct vfs_handle_struct *handle, struct smb_filename *smb_fname)
{
	return vfs_owfs_stat_path(handle, smb_fname, true);
}

static int vfs_owfs_lstat(struct vfs_handle_struct *handle, struct smb_filename *smb_fname)
{
	return vfs_owfs_stat_path(handle, smb_fname, false);
}

static int vfs_owfs_fstat(struct vfs_handle_struct *handle, files_struct *fsp, SMB_STRUCT_STAT *sbuf)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_attr a;
	int ret;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	ret = owfs_gw_getattr(fh->config->gw, fh->ino, &a);
	if (ret != 0) {
		return status_code(ret);
	}
	owfs_to_stat(sbuf, &a);
	return 0;
}

static int vfs_owfs_fstatat(struct vfs_handle_struct *handle,
			    const struct files_struct *dirfsp,
			    const struct smb_filename *smb_fname,
			    SMB_STRUCT_STAT *sbuf,
			    int flags)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_attr a;
	uint64_t dir;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret == 0) {
		ret = owfs_resolve(handle, config, dir, smb_fname->base_name, !(flags & AT_SYMLINK_NOFOLLOW), &a);
	}
	if (ret != 0) {
		return status_code(ret);
	}
	owfs_to_stat(sbuf, &a);
	return 0;
}

static int vfs_owfs_unlinkat(struct vfs_handle_struct *handle,
			     struct files_struct *dirfsp,
			     const struct smb_filename *smb_fname,
			     int flags)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	uint64_t dir;
	const char *leaf = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	if (smb_fname->stream_name != NULL) {
		errno = ENOENT;
		return -1;
	}
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret == 0) {
		ret = owfs_parent(handle, config, dir, smb_fname->base_name, &dir, &leaf);
	}
	if (ret == 0) {
		owfs_caller(handle, &c);
		if (flags & AT_REMOVEDIR) {
			ret = owfs_gw_rmdir(config->gw, &c, dir, leaf);
		} else {
			ret = owfs_gw_unlink(config->gw, &c, dir, leaf);
		}
	}
	return status_code(ret);
}

static int owfs_setattr_fsp(struct vfs_handle_struct *handle, files_struct *fsp, struct owfs_gw_setattr *s)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	return status_code(owfs_gw_setattr(fh->config->gw, &c, fh->ino, s, NULL));
}

static int vfs_owfs_fchmod(struct vfs_handle_struct *handle, files_struct *fsp, mode_t mode)
{
	struct owfs_gw_setattr s = {.mask = OWFS_GW_SET_MODE, .mode = mode & 07777};

	return owfs_setattr_fsp(handle, fsp, &s);
}

static int vfs_owfs_fchown(struct vfs_handle_struct *handle, files_struct *fsp, uid_t uid, gid_t gid)
{
	struct owfs_gw_setattr s = {0};

	if (uid != (uid_t)-1) {
		s.mask |= OWFS_GW_SET_UID;
		s.uid = uid;
	}
	if (gid != (gid_t)-1) {
		s.mask |= OWFS_GW_SET_GID;
		s.gid = gid;
	}
	return owfs_setattr_fsp(handle, fsp, &s);
}

static int vfs_owfs_lchown(struct vfs_handle_struct *handle, const struct smb_filename *smb_fname, uid_t uid, gid_t gid)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	struct owfs_gw_setattr s = {0};
	struct owfs_gw_attr a;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_resolve(handle, config, config->cwd_ino, smb_fname->base_name, false, &a);
	if (ret != 0) {
		return status_code(ret);
	}
	if (uid != (uid_t)-1) {
		s.mask |= OWFS_GW_SET_UID;
		s.uid = uid;
	}
	if (gid != (gid_t)-1) {
		s.mask |= OWFS_GW_SET_GID;
		s.gid = gid;
	}
	owfs_caller(handle, &c);
	return status_code(owfs_gw_setattr(config->gw, &c, a.ino, &s, NULL));
}

static int vfs_owfs_chdir(struct vfs_handle_struct *handle, const struct smb_filename *smb_fname)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_attr a;
	const char *p = smb_fname->base_name;
	char *cwd = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_resolve(handle, config, config->cwd_ino, p, true, &a);
	if (ret != 0) {
		return status_code(ret);
	}
	if (!S_ISDIR(a.mode)) {
		errno = ENOTDIR;
		return -1;
	}
	if (p[0] == '/') {
		cwd = talloc_strdup(config, p);
	} else if (strcmp(p, ".") == 0) {
		return 0;
	} else if (strcmp(config->cwd, "/") == 0) {
		cwd = talloc_asprintf(config, "/%s", p);
	} else {
		cwd = talloc_asprintf(config, "%s/%s", config->cwd, p);
	}
	if (cwd == NULL) {
		errno = ENOMEM;
		return -1;
	}
	TALLOC_FREE(config->cwd);
	config->cwd = cwd;
	config->cwd_ino = a.ino;
	return 0;
}

static struct smb_filename *vfs_owfs_getwd(struct vfs_handle_struct *handle, TALLOC_CTX *ctx)
{
	struct vfs_owfs_config *config = NULL;

	GET_CONFIG(handle, config, return NULL);
	return synthetic_smb_fname(ctx, config->cwd, NULL, NULL, 0, 0);
}

static int vfs_owfs_fntimes(struct vfs_handle_struct *handle, files_struct *fsp, struct smb_file_time *ft)
{
	struct owfs_gw_setattr s = {0};
	int ret = 0;

	if (!is_omit_timespec(&ft->atime)) {
		s.mask |= OWFS_GW_SET_ATIME;
		s.atime_ns = (int64_t)ft->atime.tv_sec * 1000000000 + ft->atime.tv_nsec;
	}
	if (!is_omit_timespec(&ft->mtime)) {
		s.mask |= OWFS_GW_SET_MTIME;
		s.mtime_ns = (int64_t)ft->mtime.tv_sec * 1000000000 + ft->mtime.tv_nsec;
	}
	if (s.mask != 0) {
		ret = owfs_setattr_fsp(handle, fsp, &s);
	}
	if (ret == 0 && !is_omit_timespec(&ft->create_time)) {
		set_create_timespec_ea(fsp, ft->create_time);
	}
	return ret;
}

static int vfs_owfs_ftruncate(struct vfs_handle_struct *handle, files_struct *fsp, off_t len)
{
	struct owfs_gw_setattr s = {.mask = OWFS_GW_SET_SIZE, .size = (uint64_t)len};

	return owfs_setattr_fsp(handle, fsp, &s);
}

static int vfs_owfs_fallocate(struct vfs_handle_struct *handle, struct files_struct *fsp, uint32_t mode, off_t off, off_t len)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;
	struct owfs_gw_attr a;
	int ret;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	ret = owfs_gw_getattr(fh->config->gw, fh->ino, &a);
	if (ret != 0) {
		return status_code(ret);
	}
	if (mode & VFS_FALLOCATE_FL_PUNCH_HOLE) {
		/* No holes underneath: zero the range inside the file. */
		static const char zeros[65536];
		uint64_t p = off, end = MIN((uint64_t)(off + len), a.size);

		while (p < end) {
			size_t n = MIN(sizeof(zeros), end - p);
			int64_t w = owfs_gw_write(fh->config->gw, &c, fh->ino, p, zeros, n, 0);
			if (w < 0) {
				return status_code((int)w);
			}
			p += n;
		}
		return 0;
	}
	if (mode & VFS_FALLOCATE_FL_KEEP_SIZE) {
		return 0;
	}
	if ((uint64_t)(off + len) > a.size) {
		struct owfs_gw_setattr s = {.mask = OWFS_GW_SET_SIZE, .size = (uint64_t)(off + len)};
		return status_code(owfs_gw_setattr(fh->config->gw, &c, fh->ino, &s, NULL));
	}
	return 0;
}

/* ------------------------------------------------------------------ */
/* POSIX locks: shared with NFS clients through owfs locks. The owner  */
/* is this smbd process, as with fcntl().                              */

static const char owfs_lock_client[] = "smb";

static bool vfs_owfs_lock(struct vfs_handle_struct *handle, files_struct *fsp, int op, off_t off, off_t count, int type)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_lock conflict;
	pid_t pid = getpid();
	int ret;

	if (fh == NULL) {
		errno = EBADF;
		return false;
	}
	if (op == F_GETLK) {
		/* Samba uses getlock_fn for queries. */
		errno = EINVAL;
		return false;
	}
	if (type == F_UNLCK) {
		ret = owfs_gw_unlock(fh->config->gw, fh->ino, owfs_lock_client, sizeof(owfs_lock_client), &pid, sizeof(pid),
				     off, count);
	} else {
		ret = owfs_gw_lock(fh->config->gw, fh->ino, owfs_lock_client, sizeof(owfs_lock_client), &pid, sizeof(pid),
				   type == F_WRLCK ? OWFS_GW_LOCK_WRITE : OWFS_GW_LOCK_READ, off, count, &conflict);
	}
	if (ret != 0) {
		errno = -ret;
		return false;
	}
	return true;
}

static bool vfs_owfs_getlock(struct vfs_handle_struct *handle,
			     files_struct *fsp,
			     off_t *poffset,
			     off_t *pcount,
			     int *ptype,
			     pid_t *ppid)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_lock conflict;
	pid_t pid = getpid();
	int ret;

	if (fh == NULL) {
		errno = EBADF;
		return false;
	}
	ret = owfs_gw_testlock(fh->config->gw, fh->ino, owfs_lock_client, sizeof(owfs_lock_client), &pid, sizeof(pid),
			       *ptype == F_WRLCK ? OWFS_GW_LOCK_WRITE : OWFS_GW_LOCK_READ, *poffset, *pcount, &conflict);
	if (ret < 0) {
		errno = -ret;
		return false;
	}
	if (ret == 0) {
		*ptype = F_UNLCK;
		return true;
	}
	*poffset = conflict.start;
	*pcount = conflict.len;
	*ptype = conflict.type == OWFS_GW_LOCK_WRITE ? F_WRLCK : F_RDLCK;
	*ppid = 0;
	if (conflict.owner_len == sizeof(pid_t)) {
		memcpy(ppid, conflict.owner, sizeof(pid_t));
	}
	return true;
}

static int vfs_owfs_filesystem_sharemode(struct vfs_handle_struct *handle,
					 files_struct *fsp,
					 uint32_t share_access,
					 uint32_t access_mask)
{
	/* Share modes are enforced by smbd's own database. */
	return 0;
}

static int vfs_owfs_fcntl(vfs_handle_struct *handle, files_struct *fsp, int cmd, va_list cmd_arg)
{
	/* Only vfs_set_blocking() calls this, to clear O_NONBLOCK. */
	if (cmd == F_GETFL) {
		return 0;
	}
	if (cmd == F_SETFL) {
		va_list dup;
		int opt;

		va_copy(dup, cmd_arg);
		opt = va_arg(dup, int);
		va_end(dup);
		if (opt == 0) {
			return 0;
		}
	}
	errno = EINVAL;
	return -1;
}

static int vfs_owfs_linux_setlease(struct vfs_handle_struct *handle, files_struct *fsp, int leasetype)
{
	errno = ENOSYS;
	return -1;
}

/* ------------------------------------------------------------------ */
/* Links and special files                                            */

static int vfs_owfs_symlinkat(struct vfs_handle_struct *handle,
			      const struct smb_filename *link_target,
			      struct files_struct *dirfsp,
			      const struct smb_filename *new_smb_fname)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	uint64_t dir;
	const char *leaf = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret == 0) {
		ret = owfs_parent(handle, config, dir, new_smb_fname->base_name, &dir, &leaf);
	}
	if (ret == 0) {
		owfs_caller(handle, &c);
		ret = owfs_gw_symlink(config->gw, &c, dir, leaf, link_target->base_name, NULL);
	}
	return status_code(ret);
}

static int vfs_owfs_readlinkat(struct vfs_handle_struct *handle,
			       const struct files_struct *dirfsp,
			       const struct smb_filename *smb_fname,
			       char *buf,
			       size_t bufsiz)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	struct owfs_gw_attr a;
	uint64_t dir;
	int64_t n;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret != 0) {
		return status_code(ret);
	}
	if (smb_fname->base_name[0] == '\0') {
		ret = owfs_gw_getattr(config->gw, dir, &a);
	} else {
		ret = owfs_resolve(handle, config, dir, smb_fname->base_name, false, &a);
	}
	if (ret != 0) {
		return status_code(ret);
	}
	owfs_caller(handle, &c);
	n = owfs_gw_readlink(config->gw, &c, a.ino, buf, bufsiz);
	if (n < 0) {
		return status_code((int)n);
	}
	return (int)MIN((size_t)n, bufsiz);
}

static int vfs_owfs_linkat(struct vfs_handle_struct *handle,
			   files_struct *srcfsp,
			   const struct smb_filename *old_smb_fname,
			   files_struct *dstfsp,
			   const struct smb_filename *new_smb_fname,
			   int flags)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	struct owfs_gw_attr a;
	uint64_t sdir, ddir;
	const char *leaf = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	if (flags & (AT_EMPTY_PATH | AT_SYMLINK_FOLLOW)) {
		errno = ENOTSUP;
		return -1;
	}
	ret = owfs_dir_of(handle, config, srcfsp, &sdir);
	if (ret == 0) {
		ret = owfs_resolve(handle, config, sdir, old_smb_fname->base_name, false, &a);
	}
	if (ret == 0) {
		ret = owfs_dir_of(handle, config, dstfsp, &ddir);
	}
	if (ret == 0) {
		ret = owfs_parent(handle, config, ddir, new_smb_fname->base_name, &ddir, &leaf);
	}
	if (ret == 0) {
		owfs_caller(handle, &c);
		ret = owfs_gw_link(config->gw, &c, a.ino, ddir, leaf);
	}
	return status_code(ret);
}

static int vfs_owfs_mknodat(struct vfs_handle_struct *handle,
			    files_struct *dirfsp,
			    const struct smb_filename *smb_fname,
			    mode_t mode,
			    SMB_DEV_T dev)
{
	struct vfs_owfs_config *config = NULL;
	struct owfs_gw_caller c;
	uint64_t dir;
	const char *leaf = NULL;
	int ret;

	GET_CONFIG(handle, config, return -1);
	ret = owfs_dir_of(handle, config, dirfsp, &dir);
	if (ret == 0) {
		ret = owfs_parent(handle, config, dir, smb_fname->base_name, &dir, &leaf);
	}
	if (ret == 0) {
		owfs_caller(handle, &c);
		ret = owfs_gw_mknod(config->gw, &c, dir, leaf, mode & S_IFMT, mode & 07777, major(dev), minor(dev), NULL);
	}
	return status_code(ret);
}

static struct smb_filename *vfs_owfs_realpath(struct vfs_handle_struct *handle,
					      TALLOC_CTX *ctx,
					      const struct smb_filename *smb_fname)
{
	struct vfs_owfs_config *config = NULL;
	const char *path = smb_fname->base_name;
	char *result = NULL;
	struct smb_filename *out = NULL;

	GET_CONFIG(handle, config, return NULL);
	if (path[0] == '/') {
		result = talloc_strdup(ctx, path);
	} else if (strcmp(path, ".") == 0) {
		result = talloc_strdup(ctx, config->cwd);
	} else if (strncmp(path, "./", 2) == 0) {
		result = talloc_asprintf(ctx, "%s/%s", strcmp(config->cwd, "/") ? config->cwd : "", path + 2);
	} else {
		result = talloc_asprintf(ctx, "%s/%s", strcmp(config->cwd, "/") ? config->cwd : "", path);
	}
	if (result == NULL) {
		return NULL;
	}
	out = synthetic_smb_fname(ctx, result, NULL, NULL, 0, 0);
	TALLOC_FREE(result);
	return out;
}

static NTSTATUS vfs_owfs_get_real_filename_at(struct vfs_handle_struct *handle,
					      struct files_struct *dirfsp,
					      const char *name,
					      TALLOC_CTX *mem_ctx,
					      char **found_name)
{
	/* Case-sensitive filesystem: let smbd scan the directory. */
	return NT_STATUS_NOT_SUPPORTED;
}

static const char *vfs_owfs_connectpath(struct vfs_handle_struct *handle,
					const struct files_struct *dirfsp,
					const struct smb_filename *smb_fname)
{
	return handle->conn->connectpath;
}

static NTSTATUS vfs_owfs_create_dfs_pathat(struct vfs_handle_struct *handle,
					   struct files_struct *dirfsp,
					   const struct smb_filename *smb_fname,
					   const struct referral *reflist,
					   size_t referral_count)
{
	return NT_STATUS_NOT_SUPPORTED;
}

static NTSTATUS vfs_owfs_read_dfs_pathat(struct vfs_handle_struct *handle,
					 TALLOC_CTX *mem_ctx,
					 struct files_struct *dirfsp,
					 struct smb_filename *smb_fname,
					 struct referral **ppreflist,
					 size_t *preferral_count)
{
	return NT_STATUS_NOT_SUPPORTED;
}

static NTSTATUS vfs_owfs_fget_dos_attributes(struct vfs_handle_struct *handle, struct files_struct *fsp, uint32_t *dosmode)
{
	struct timespec saved_btime = fsp->fsp_name->st.st_ex_btime;
	NTSTATUS status = fget_ea_dos_attribute(fsp, dosmode);

	/* owfs's own birth time is the truth, not the copy in the EA. */
	fsp->fsp_name->st.st_ex_btime = saved_btime;
	return status;
}

static NTSTATUS vfs_owfs_fset_dos_attributes(struct vfs_handle_struct *handle, struct files_struct *fsp, uint32_t dosmode)
{
	struct timespec saved_btime = fsp->fsp_name->st.st_ex_btime;
	NTSTATUS status = set_ea_dos_attribute(handle->conn, fsp->fsp_name, dosmode);

	fsp->fsp_name->st.st_ex_btime = saved_btime;
	return status;
}

/* ------------------------------------------------------------------ */
/* Extended attributes                                                */

static ssize_t vfs_owfs_fgetxattr(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name, void *value, size_t size)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	return lstatus_code(owfs_gw_getxattr(fh->config->gw, &c, fh->ino, name, value, size));
}

static ssize_t vfs_owfs_flistxattr(struct vfs_handle_struct *handle, struct files_struct *fsp, char *list, size_t size)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	return lstatus_code(owfs_gw_listxattr(fh->config->gw, &c, fh->ino, list, size));
}

static int vfs_owfs_fremovexattr(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	owfs_caller(handle, &c);
	return status_code(owfs_gw_removexattr(fh->config->gw, &c, fh->ino, name));
}

static int vfs_owfs_fsetxattr(struct vfs_handle_struct *handle,
			      struct files_struct *fsp,
			      const char *name,
			      const void *value,
			      size_t size,
			      int flags)
{
	struct vfs_owfs_fh *fh = owfs_fh(handle, fsp);
	struct owfs_gw_caller c;
	int flag = OWFS_GW_XATTR_EITHER;

	if (fh == NULL) {
		errno = EBADF;
		return -1;
	}
	if (flags & XATTR_CREATE) {
		flag = OWFS_GW_XATTR_CREATE;
	} else if (flags & XATTR_REPLACE) {
		flag = OWFS_GW_XATTR_REPLACE;
	}
	owfs_caller(handle, &c);
	return status_code(owfs_gw_setxattr(fh->config->gw, &c, fh->ino, name, value, size, flag));
}

static struct vfs_fn_pointers owfs_fns = {
	/* Disk operations */
	.connect_fn = vfs_owfs_connect,
	.disconnect_fn = vfs_owfs_disconnect,
	.disk_free_fn = vfs_owfs_disk_free,
	.get_quota_fn = vfs_not_implemented_get_quota,
	.set_quota_fn = vfs_not_implemented_set_quota,
	.statvfs_fn = vfs_owfs_statvfs,
	.fs_capabilities_fn = vfs_owfs_fs_capabilities,

	/* Directory operations */
	.fdopendir_fn = vfs_owfs_fdopendir,
	.readdir_fn = vfs_owfs_readdir,
	.rewind_dir_fn = vfs_owfs_rewinddir,
	.mkdirat_fn = vfs_owfs_mkdirat,
	.closedir_fn = vfs_owfs_closedir,

	/* File operations */
	.create_dfs_pathat_fn = vfs_owfs_create_dfs_pathat,
	.read_dfs_pathat_fn = vfs_owfs_read_dfs_pathat,
	.openat_fn = vfs_owfs_openat,
	.close_fn = vfs_owfs_close,
	.pread_fn = vfs_owfs_pread,
	.pread_send_fn = vfs_owfs_pread_send,
	.pread_recv_fn = vfs_owfs_aio_recv,
	.pwrite_fn = vfs_owfs_pwrite,
	.pwrite_send_fn = vfs_owfs_pwrite_send,
	.pwrite_recv_fn = vfs_owfs_aio_recv,
	.lseek_fn = vfs_owfs_lseek,
	.sendfile_fn = vfs_owfs_sendfile,
	.recvfile_fn = vfs_owfs_recvfile,
	.renameat_fn = vfs_owfs_renameat,
	.fsync_send_fn = vfs_owfs_fsync_send,
	.fsync_recv_fn = vfs_owfs_fsync_recv,
	.stat_fn = vfs_owfs_stat,
	.fstat_fn = vfs_owfs_fstat,
	.lstat_fn = vfs_owfs_lstat,
	.fstatat_fn = vfs_owfs_fstatat,
	.unlinkat_fn = vfs_owfs_unlinkat,
	.fchmod_fn = vfs_owfs_fchmod,
	.fchown_fn = vfs_owfs_fchown,
	.lchown_fn = vfs_owfs_lchown,
	.chdir_fn = vfs_owfs_chdir,
	.getwd_fn = vfs_owfs_getwd,
	.fntimes_fn = vfs_owfs_fntimes,
	.ftruncate_fn = vfs_owfs_ftruncate,
	.fallocate_fn = vfs_owfs_fallocate,
	.lock_fn = vfs_owfs_lock,
	.filesystem_sharemode_fn = vfs_owfs_filesystem_sharemode,
	.fcntl_fn = vfs_owfs_fcntl,
	.linux_setlease_fn = vfs_owfs_linux_setlease,
	.getlock_fn = vfs_owfs_getlock,
	.symlinkat_fn = vfs_owfs_symlinkat,
	.readlinkat_fn = vfs_owfs_readlinkat,
	.linkat_fn = vfs_owfs_linkat,
	.mknodat_fn = vfs_owfs_mknodat,
	.realpath_fn = vfs_owfs_realpath,
	.fchflags_fn = vfs_not_implemented_fchflags,
	.get_real_filename_at_fn = vfs_owfs_get_real_filename_at,
	.connectpath_fn = vfs_owfs_connectpath,
	.fget_dos_attributes_fn = vfs_owfs_fget_dos_attributes,
	.fset_dos_attributes_fn = vfs_owfs_fset_dos_attributes,

	/* EA operations. */
	.getxattrat_send_fn = vfs_not_implemented_getxattrat_send,
	.getxattrat_recv_fn = vfs_not_implemented_getxattrat_recv,
	.fgetxattr_fn = vfs_owfs_fgetxattr,
	.flistxattr_fn = vfs_owfs_flistxattr,
	.fremovexattr_fn = vfs_owfs_fremovexattr,
	.fsetxattr_fn = vfs_owfs_fsetxattr,

	/* POSIX ACLs, stored in system.posix_acl_* xattrs */
	.sys_acl_get_fd_fn = posixacl_xattr_acl_get_fd,
	.sys_acl_blob_get_fd_fn = posix_sys_acl_blob_get_fd,
	.sys_acl_set_fd_fn = posixacl_xattr_acl_set_fd,
	.sys_acl_delete_def_fd_fn = posixacl_xattr_acl_delete_def_fd,

	/* aio operations */
	.aio_force_fn = vfs_not_implemented_aio_force,
};

static_decl_vfs;
NTSTATUS vfs_owfs_init(TALLOC_CTX *ctx)
{
	return smb_register_vfs(SMB_VFS_INTERFACE_VERSION, "owfs", &owfs_fns);
}
