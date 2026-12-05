// SPDX-License-Identifier: MIT OR Apache-2.0
// owx over DPDK (docs/design-afxdp.md "DPDK"): a thin C layer between Rust
// and DPDK. rx/tx bursts and mbuf helpers are inline functions in DPDK's
// headers, and this keeps DPDK's struct layouts out of Rust (as owfs-spdk's
// shim does). Built by owfs-wire's build.rs with feature `dpdk`.
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_ethdev.h>
#include <rte_lcore.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>

static struct rte_mempool *pools[RTE_MAX_ETHPORTS];

// 0, or a negative errno. Call once per process.
int owxd_eal_init(int argc, char **argv)
{
    int r = rte_eal_init(argc, argv);
    return r < 0 ? -rte_errno : 0;
}

// The port id of a probed device (e.g. "net_af_packet0" or a PCI address).
int owxd_port_by_name(const char *name, uint16_t *port)
{
    return rte_eth_dev_get_port_by_name(name, port);
}

// Configure and start `port` with `nq` queue pairs of `ring` descriptors,
// an mbuf pool of `mbufs` buffers big enough for `mtu`, RSS over IP/UDP when
// nq > 1. Writes the port's MAC and its MTU. 0 or a negative errno.
int owxd_port_start(uint16_t port, uint16_t nq, uint16_t ring, uint32_t mbufs, uint16_t *mtu, uint8_t mac[6])
{
    struct rte_eth_dev_info info;
    int r = rte_eth_dev_info_get(port, &info);
    if (r < 0)
        return r;
    if (nq > info.max_rx_queues || nq > info.max_tx_queues)
        return -EINVAL;
    uint16_t m = 1500;
    if (rte_eth_dev_get_mtu(port, &m) < 0)
        m = 1500;
    *mtu = m;
    char name[RTE_MEMPOOL_NAMESIZE];
    snprintf(name, sizeof name, "owx-%u", port);
    uint32_t room = RTE_PKTMBUF_HEADROOM + m + RTE_ETHER_HDR_LEN + RTE_ETHER_CRC_LEN;
    if (room < RTE_MBUF_DEFAULT_BUF_SIZE)
        room = RTE_MBUF_DEFAULT_BUF_SIZE;
    // No per-lcore cache: the owx I/O thread is not an EAL lcore.
    pools[port] = rte_pktmbuf_pool_create(name, mbufs, 0, 0, room, rte_eth_dev_socket_id(port));
    if (!pools[port])
        return -rte_errno;
    struct rte_eth_conf conf;
    memset(&conf, 0, sizeof conf);
    if (nq > 1) {
        conf.rxmode.mq_mode = RTE_ETH_MQ_RX_RSS;
        conf.rx_adv_conf.rss_conf.rss_hf = (RTE_ETH_RSS_IP | RTE_ETH_RSS_UDP) & info.flow_type_rss_offloads;
    }
    if ((r = rte_eth_dev_configure(port, nq, nq, &conf)) < 0)
        return r;
    uint16_t rxd = ring, txd = ring;
    if ((r = rte_eth_dev_adjust_nb_rx_tx_desc(port, &rxd, &txd)) < 0)
        return r;
    for (uint16_t q = 0; q < nq; q++) {
        if ((r = rte_eth_rx_queue_setup(port, q, rxd, rte_eth_dev_socket_id(port), NULL, pools[port])) < 0)
            return r;
        if ((r = rte_eth_tx_queue_setup(port, q, txd, rte_eth_dev_socket_id(port), NULL)) < 0)
            return r;
    }
    if ((r = rte_eth_dev_start(port)) < 0)
        return r;
    struct rte_ether_addr a;
    if ((r = rte_eth_macaddr_get(port, &a)) < 0)
        return r;
    memcpy(mac, a.addr_bytes, 6);
    return 0;
}

void owxd_port_stop(uint16_t port)
{
    rte_eth_dev_stop(port);
    rte_eth_dev_close(port);
    if (pools[port]) {
        rte_mempool_free(pools[port]);
        pools[port] = NULL;
    }
}

uint16_t owxd_rx(uint16_t port, uint16_t q, void **bufs, uint16_t n)
{
    return rte_eth_rx_burst(port, q, (struct rte_mbuf **)bufs, n);
}

// A received frame's bytes; NULL for a chained mbuf (owx frames fit one).
const uint8_t *owxd_data(void *mb, uint32_t *len)
{
    struct rte_mbuf *m = mb;
    if (m->nb_segs != 1)
        return NULL;
    *len = m->data_len;
    return rte_pktmbuf_mtod(m, const uint8_t *);
}

void owxd_free(void *mb)
{
    rte_pktmbuf_free((struct rte_mbuf *)mb);
}

// A fresh mbuf from `port`'s pool, its data area and room; NULL when empty.
void *owxd_alloc(uint16_t port, uint8_t **data, uint32_t *room)
{
    struct rte_mbuf *m = rte_pktmbuf_alloc(pools[port]);
    if (!m)
        return NULL;
    *data = rte_pktmbuf_mtod(m, uint8_t *);
    *room = rte_pktmbuf_tailroom(m);
    return m;
}

void owxd_set_len(void *mb, uint32_t len)
{
    struct rte_mbuf *m = mb;
    m->data_len = (uint16_t)len;
    m->pkt_len = len;
}

// Sends what the device takes; the rest stays with the caller.
uint16_t owxd_tx(uint16_t port, uint16_t q, void **bufs, uint16_t n)
{
    return rte_eth_tx_burst(port, q, (struct rte_mbuf **)bufs, n);
}
