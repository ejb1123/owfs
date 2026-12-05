/*
 * Thin C layer between owfs-spdk (Rust) and SPDK's NVMe driver.
 *
 * Rust only sees opaque pointers and plain integers: SPDK's option structs
 * (spdk_env_opts, spdk_nvme_ctrlr_opts, spdk_nvme_transport_id, ...) change
 * between releases, and compiling this file against the installed headers
 * keeps their layouts right without hand-written bindings.
 *
 * SPDK is BSD-3-Clause; this file is part of owfs (MIT OR Apache-2.0).
 */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "spdk/env.h"
#include "spdk/nvme.h"

/* Completion callback implemented in Rust: status 0 = success, otherwise
 * (status code type << 8) | status code, or -errno. */
extern void owfs_spdk_complete(void *arg, int status);

struct owfs_spdk_info {
	uint64_t ns_bytes;
	uint32_t sector;
	uint32_t max_xfer;      /* bytes per command before SPDK splits it */
	uint32_t max_qdepth;    /* io queue entries the controller allows */
	uint32_t vwc;           /* volatile write cache present */
	uint32_t pcie;          /* local PCIe controller (vs NVMe-oF) */
	char model[41];
	char serial[21];
	char firmware[9];
};

struct owfs_spdk_dev {
	struct spdk_nvme_ctrlr *ctrlr;
	struct spdk_nvme_ns *ns;
};

static void copy_trimmed(char *dst, const void *src, size_t n)
{
	memcpy(dst, src, n);
	dst[n] = 0;
	for (size_t i = n; i > 0 && (dst[i - 1] == ' ' || dst[i - 1] == 0); i--) {
		dst[i - 1] = 0;
	}
}

int owfs_spdk_env_init(const char *name, int mem_mb, int no_huge, int no_pci, const char *pci_allow)
{
	struct spdk_env_opts opts;
	struct spdk_pci_addr allow;

	opts.opts_size = sizeof(opts);
	spdk_env_opts_init(&opts);
	opts.name = name;
	opts.shm_id = -1; /* private: file prefix spdk_pid<pid>, no shared memory with others */
	opts.mem_size = mem_mb;
	opts.no_huge = no_huge != 0;
	opts.no_pci = no_pci != 0;
	if (!opts.no_pci && pci_allow && pci_allow[0]) {
		/* Probe nothing but the one controller we were given. */
		if (spdk_pci_addr_parse(&allow, pci_allow) != 0) {
			return -EINVAL;
		}
		opts.pci_allowed = &allow;
		opts.num_pci_addr = 1;
	}
	return spdk_env_init(&opts);
}

void *owfs_spdk_connect(const char *trid_str, uint32_t nsid, struct owfs_spdk_info *info, char *err, size_t errlen)
{
	struct spdk_nvme_transport_id trid;
	struct spdk_nvme_ctrlr_opts copts;
	struct spdk_nvme_io_qpair_opts qopts;
	struct owfs_spdk_dev *dev;
	const struct spdk_nvme_ctrlr_data *cd;

	memset(&trid, 0, sizeof(trid));
	if (spdk_nvme_transport_id_parse(&trid, trid_str) != 0) {
		snprintf(err, errlen, "bad transport id %s", trid_str);
		return NULL;
	}
	if (trid.subnqn[0] == 0) {
		snprintf(trid.subnqn, sizeof(trid.subnqn), "%s", SPDK_NVMF_DISCOVERY_NQN);
	}
	spdk_nvme_ctrlr_get_default_ctrlr_opts(&copts, sizeof(copts));
	struct spdk_nvme_ctrlr *ctrlr = spdk_nvme_connect(&trid, &copts, sizeof(copts));
	if (!ctrlr) {
		snprintf(err, errlen, "cannot attach NVMe controller %s", trid_str);
		return NULL;
	}
	struct spdk_nvme_ns *ns = spdk_nvme_ctrlr_get_ns(ctrlr, nsid);
	if (!ns || !spdk_nvme_ns_is_active(ns)) {
		snprintf(err, errlen, "namespace %u is not active on %s", nsid, trid_str);
		spdk_nvme_detach(ctrlr);
		return NULL;
	}
	dev = calloc(1, sizeof(*dev));
	if (!dev) {
		spdk_nvme_detach(ctrlr);
		snprintf(err, errlen, "out of memory");
		return NULL;
	}
	dev->ctrlr = ctrlr;
	dev->ns = ns;

	cd = spdk_nvme_ctrlr_get_data(ctrlr);
	spdk_nvme_ctrlr_get_default_io_qpair_opts(ctrlr, &qopts, sizeof(qopts));
	memset(info, 0, sizeof(*info));
	info->ns_bytes = spdk_nvme_ns_get_size(ns);
	info->sector = spdk_nvme_ns_get_sector_size(ns);
	info->max_xfer = spdk_nvme_ns_get_max_io_xfer_size(ns);
	info->max_qdepth = spdk_nvme_ctrlr_get_opts(ctrlr)->io_queue_size;
	info->vwc = cd->vwc.present;
	info->pcie = trid.trtype == SPDK_NVME_TRANSPORT_PCIE;
	copy_trimmed(info->model, cd->mn, sizeof(cd->mn));
	copy_trimmed(info->serial, cd->sn, sizeof(cd->sn));
	copy_trimmed(info->firmware, cd->fr, sizeof(cd->fr));
	return dev;
}

void owfs_spdk_detach(void *d)
{
	struct owfs_spdk_dev *dev = d;
	spdk_nvme_detach(dev->ctrlr);
	free(dev);
}

/* Admin queue: keep-alive for NVMe-oF, async events, failure detection.
 * Thread-safe against I/O qpairs (SPDK locks the admin queue). */
int owfs_spdk_admin_poll(void *d)
{
	struct owfs_spdk_dev *dev = d;
	return spdk_nvme_ctrlr_process_admin_completions(dev->ctrlr);
}

int owfs_spdk_failed(void *d)
{
	struct owfs_spdk_dev *dev = d;
	return spdk_nvme_ctrlr_is_failed(dev->ctrlr);
}

/* Get Log Page (SMART 0x02, error log 0x01, ...) on the admin queue, the
 * same command the kernel's NVME_IOCTL_ADMIN_CMD sends: for drive health
 * while the drive is on vfio-pci and /dev/nvmeX is gone. The admin poller
 * thread may reap the completion instead of us (SPDK locks the admin
 * queue), so the context is on the heap and the flag atomic. On timeout the
 * context and buffer are leaked on purpose: the command may still finish.
 * Returns 0, the NVMe status ((sct << 8) | sc), or -errno. */
struct log_ctx {
	int done;
	int status;
};

static void log_cb(void *arg, const struct spdk_nvme_cpl *cpl)
{
	struct log_ctx *c = arg;
	c->status = spdk_nvme_cpl_is_error(cpl) ? (cpl->status.sct << 8) | cpl->status.sc : 0;
	__atomic_store_n(&c->done, 1, __ATOMIC_RELEASE);
}

int owfs_spdk_get_log_page(void *d, uint8_t lid, void *out, uint32_t len, uint32_t timeout_ms)
{
	struct owfs_spdk_dev *dev = d;
	if (len == 0 || len % 4) {
		return -EINVAL;
	}
	if (spdk_nvme_ctrlr_is_failed(dev->ctrlr)) {
		return -ENXIO;
	}
	struct log_ctx *c = calloc(1, sizeof(*c));
	void *buf = spdk_dma_zmalloc(len, 4096, NULL);
	if (!c || !buf) {
		free(c);
		spdk_dma_free(buf);
		return -ENOMEM;
	}
	int rc = spdk_nvme_ctrlr_cmd_get_log_page(dev->ctrlr, lid, SPDK_NVME_GLOBAL_NS_TAG, buf, len, 0,
						  log_cb, c);
	if (rc) {
		free(c);
		spdk_dma_free(buf);
		return rc;
	}
	uint64_t deadline = spdk_get_ticks() + spdk_get_ticks_hz() / 1000 * timeout_ms;
	while (!__atomic_load_n(&c->done, __ATOMIC_ACQUIRE)) {
		if (spdk_nvme_ctrlr_process_admin_completions(dev->ctrlr) < 0 ||
		    spdk_get_ticks() > deadline) {
			return spdk_nvme_ctrlr_is_failed(dev->ctrlr) ? -ENXIO : -ETIMEDOUT; /* c, buf leak */
		}
	}
	rc = c->status;
	if (rc == 0) {
		memcpy(out, buf, len);
	}
	free(c);
	spdk_dma_free(buf);
	return rc;
}

void *owfs_spdk_qpair_alloc(void *d, uint32_t depth, uint32_t requests)
{
	struct owfs_spdk_dev *dev = d;
	struct spdk_nvme_io_qpair_opts o;

	spdk_nvme_ctrlr_get_default_io_qpair_opts(dev->ctrlr, &o, sizeof(o));
	if (depth && depth < o.io_queue_size) {
		o.io_queue_size = depth;
	}
	if (requests > o.io_queue_requests) {
		o.io_queue_requests = requests;
	}
	return spdk_nvme_ctrlr_alloc_io_qpair(dev->ctrlr, &o, sizeof(o));
}

uint32_t owfs_spdk_qpair_depth(void *d, uint32_t depth)
{
	struct owfs_spdk_dev *dev = d;
	struct spdk_nvme_io_qpair_opts o;

	spdk_nvme_ctrlr_get_default_io_qpair_opts(dev->ctrlr, &o, sizeof(o));
	return depth && depth < o.io_queue_size ? depth : o.io_queue_size;
}

void owfs_spdk_qpair_free(void *qp)
{
	spdk_nvme_ctrlr_free_io_qpair(qp);
}

static void done_cb(void *arg, const struct spdk_nvme_cpl *cpl)
{
	int status = 0;
	if (spdk_nvme_cpl_is_error(cpl)) {
		status = ((int)cpl->status.sct << 8) | cpl->status.sc;
		if (status == 0) {
			status = -EIO;
		}
	}
	owfs_spdk_complete(arg, status);
}

/* op: 0 read, 1 write, 2 flush, 3 write with FUA. Returns 0 or -errno
 * (-ENOMEM: no free request objects, retry after completions). */
int owfs_spdk_submit(void *d, void *qp, int op, void *buf, uint64_t lba, uint32_t count, void *arg)
{
	struct owfs_spdk_dev *dev = d;
	switch (op) {
	case 0:
		return spdk_nvme_ns_cmd_read(dev->ns, qp, buf, lba, count, done_cb, arg, 0);
	case 1:
		return spdk_nvme_ns_cmd_write(dev->ns, qp, buf, lba, count, done_cb, arg, 0);
	case 2:
		return spdk_nvme_ns_cmd_flush(dev->ns, qp, done_cb, arg);
	case 3:
		return spdk_nvme_ns_cmd_write(dev->ns, qp, buf, lba, count, done_cb, arg,
					      SPDK_NVME_IO_FLAGS_FORCE_UNIT_ACCESS);
	default:
		return -EINVAL;
	}
}

int32_t owfs_spdk_poll(void *qp, uint32_t max)
{
	return spdk_nvme_qpair_process_completions(qp, max);
}

void *owfs_spdk_dma_alloc(size_t size)
{
	return spdk_dma_malloc(size, 4096, NULL);
}

void owfs_spdk_dma_free(void *buf)
{
	spdk_dma_free(buf);
}
