// SPDX-License-Identifier: GPL-2.0
// owx XDP program (docs/design-afxdp.md): IPv4/UDP frames to the owx port go
// to the AF_XDP socket of the queue they arrived on; everything else (SSH,
// ARP, other UDP, IPv6, fragments) passes to the kernel untouched.
//
// Only kernel uapi headers: no libbpf-dev needed. Built by owfs-wire's
// build.rs with `clang -O2 -target bpfel`, loaded and attached by aya.
#include <linux/bpf.h>
#include <linux/if_ether.h>
#include <linux/in.h>
#include <linux/ip.h>
#include <linux/udp.h>

#define SEC(name) __attribute__((section(name), used))

// Helper ids from linux/bpf.h's __BPF_FUNC_MAPPER.
static void *(*bpf_map_lookup_elem)(void *map, const void *key) = (void *)BPF_FUNC_map_lookup_elem;
static long (*bpf_redirect_map)(void *map, __u64 key, __u64 flags) = (void *)BPF_FUNC_redirect_map;

// Legacy map definitions (section "maps"), which aya reads without BTF.
struct bpf_map_def {
    unsigned int type;
    unsigned int key_size;
    unsigned int value_size;
    unsigned int max_entries;
    unsigned int map_flags;
};

// rx queue index -> AF_XDP socket.
struct bpf_map_def SEC("maps") xsks_map = {
    .type = BPF_MAP_TYPE_XSKMAP,
    .key_size = 4,
    .value_size = 4,
    .max_entries = 64,
};

// [0] = owx UDP port, network byte order (in the low 16 bits).
struct bpf_map_def SEC("maps") owx_port = {
    .type = BPF_MAP_TYPE_ARRAY,
    .key_size = 4,
    .value_size = 4,
    .max_entries = 1,
};

SEC("xdp")
int owx(struct xdp_md *ctx)
{
    void *data = (void *)(long)ctx->data;
    void *end = (void *)(long)ctx->data_end;

    struct ethhdr *eth = data;
    if ((void *)(eth + 1) > end || eth->h_proto != __builtin_bswap16(ETH_P_IP))
        return XDP_PASS;
    struct iphdr *ip = (void *)(eth + 1);
    if ((void *)(ip + 1) > end || ip->ihl != 5 || ip->protocol != IPPROTO_UDP)
        return XDP_PASS;
    if (ip->frag_off & __builtin_bswap16(0x3fff)) // MF flag or an offset: a fragment
        return XDP_PASS;
    struct udphdr *udp = (void *)(ip + 1);
    if ((void *)(udp + 1) > end)
        return XDP_PASS;

    __u32 key = 0;
    __u32 *port = bpf_map_lookup_elem(&owx_port, &key);
    if (!port || *port == 0 || udp->dest != (__u16)*port)
        return XDP_PASS;
    // No socket on this queue: pass (the kernel answers with ICMP port
    // unreachable, so a misrouted flow shows up instead of vanishing).
    return bpf_redirect_map(&xsks_map, ctx->rx_queue_index, XDP_PASS);
}

char _license[] SEC("license") = "GPL";
