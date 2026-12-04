//! Two `Conn`s over a simulated link in virtual time: latency, jitter
//! (reordering), loss, duplication, blackouts and targeted drops, all from a
//! seeded generator so every failure reproduces.

use super::conn::{Config, Conn};
use super::proto::{Header, Kind, HEADER_LEN};
use std::cmp::Reverse;
use std::collections::BinaryHeap;

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn chance(&mut self, p: f64) -> bool {
        ((self.next_u64() >> 11) as f64 / (1u64 << 53) as f64) < p
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }
}

#[derive(Clone, Default)]
struct Link {
    latency_us: u64,
    jitter_us: u64,
    loss: f64,
    dup: f64,
    /// Drop everything sent in [start, end).
    blackout: Option<(u64, u64)>,
    /// Hold everything sent in [start, end) until end (a stalled peer or
    /// path: late, not lost).
    hold: Option<(u64, u64)>,
}

/// (arrival time, sending order, to side, frame).
type InFlight = (u64, u64, usize, Vec<u8>);

type Filter = Box<dyn FnMut(usize, &Header, u64) -> bool>;

struct Sim {
    conns: [Conn; 2],
    link: Link,
    rng: Rng,
    now: u64,
    wire: BinaryHeap<Reverse<InFlight>>,
    order: u64,
    /// Return true to drop a frame (side it comes from, header, time).
    filter: Option<Filter>,
    /// Hand received messages to the test (false: leave them queued).
    take: [bool; 2],
    got: [Vec<Vec<u8>>; 2],
}

impl Sim {
    fn new(cfg: Config, isn: [u32; 2], link: Link, seed: u64) -> Sim {
        Sim {
            conns: [Conn::new(cfg.clone(), 1, isn[0], isn[1]), Conn::new(cfg, 1, isn[1], isn[0])],
            link,
            rng: Rng(seed | 1),
            now: 0,
            wire: BinaryHeap::new(),
            order: 0,
            filter: None,
            take: [true, true],
            got: [Vec::new(), Vec::new()],
        }
    }

    fn step(&mut self) {
        let mut buf = vec![0u8; HEADER_LEN + 9000];
        for from in 0..2 {
            while let Some(n) = self.conns[from].poll_transmit(self.now, &mut buf) {
                let (h, _) = Header::decode(&buf[..n]).unwrap();
                let blacked = self.link.blackout.is_some_and(|(s, e)| self.now >= s && self.now < e);
                let filtered = self.filter.as_mut().is_some_and(|f| f(from, &h, self.now));
                if blacked || filtered || self.rng.chance(self.link.loss) {
                    continue;
                }
                let copies = if self.rng.chance(self.link.dup) { 2 } else { 1 };
                for _ in 0..copies {
                    let mut at = self.now + self.link.latency_us + self.rng.below(self.link.jitter_us + 1);
                    if let Some((_, e)) = self.link.hold.filter(|&(s, e)| self.now >= s && self.now < e) {
                        at = at.max(e); // `order` keeps them in sending order
                    }
                    self.order += 1;
                    self.wire.push(Reverse((at, self.order, 1 - from, buf[..n].to_vec())));
                }
            }
        }
        while self.wire.peek().is_some_and(|Reverse((at, ..))| *at <= self.now) {
            let Reverse((_, _, to, frame)) = self.wire.pop().unwrap();
            let (h, p) = Header::decode(&frame).unwrap();
            self.conns[to].on_frame(&h, p, self.now);
        }
        for i in 0..2 {
            if self.conns[i].next_timeout().is_some_and(|t| t <= self.now) {
                self.conns[i].on_timeout(self.now);
            }
            if self.take[i] {
                while let Some(m) = self.conns[i].recv() {
                    self.got[i].push(m);
                }
            }
        }
        self.now += 5;
    }

    /// Run until both sides got `want` messages and everything is idle.
    fn run(&mut self, want: [usize; 2], max_us: u64) {
        while self.now < max_us {
            self.step();
            if self.got[0].len() == want[0] && self.got[1].len() == want[1] && self.conns.iter().all(|c| c.idle()) && self.wire.is_empty() {
                return;
            }
        }
        panic!(
            "not done after {max_us} us: got {}/{} and {}/{}; stats a {:?} b {:?}",
            self.got[0].len(), want[0], self.got[1].len(), want[1], self.conns[0].stats(), self.conns[1].stats()
        );
    }
}

fn messages(seed: u64, n: usize, max: usize) -> Vec<Vec<u8>> {
    let mut r = Rng(seed | 1);
    (0..n)
        .map(|_| {
            let len = 1 + r.below(max as u64) as usize;
            (0..len).map(|_| r.next_u64() as u8).collect()
        })
        .collect()
}

/// Both directions at once; checks every message arrived once, in order,
/// byte for byte.
fn exchange(link: Link, seed: u64, isn: [u32; 2], n: usize, max: usize) -> Sim {
    let mut sim = Sim::new(Config::default(), isn, link, seed);
    let sent = [messages(seed * 3 + 1, n, max), messages(seed * 7 + 2, n, max)];
    for (i, ms) in sent.iter().enumerate() {
        for m in ms {
            sim.conns[i].send(m.clone());
        }
    }
    sim.run([n, n], 60_000_000);
    assert!(sim.got[1] == sent[0], "a→b messages differ");
    assert!(sim.got[0] == sent[1], "b→a messages differ");
    sim
}

#[test]
fn lossless_link_delivers_everything_without_retransmitting() {
    let sim = exchange(Link { latency_us: 10, ..Default::default() }, 1, [0, 1000], 60, 300_000);
    for c in &sim.conns {
        let s = c.stats();
        assert_eq!((s.retransmits, s.timeouts, s.duplicates), (0, 0, 0), "{s:?}");
        // Acks ride on the reverse data or go every ack_every frames.
        assert!(s.acks_sent <= s.data_received / 8 + 20, "{s:?}");
    }
}

#[test]
fn one_percent_loss_reordering_and_duplicates() {
    for seed in 1..6 {
        let link = Link { latency_us: 10, jitter_us: 30, loss: 0.01, dup: 0.005, ..Default::default() };
        let sim = exchange(link, seed, [seed as u32 * 77, 5], 40, 200_000);
        assert!(sim.conns.iter().any(|c| c.stats().retransmits > 0));
        assert!(sim.conns.iter().any(|c| c.stats().duplicates > 0));
    }
}

#[test]
fn ten_percent_loss_still_delivers() {
    let link = Link { latency_us: 20, jitter_us: 50, loss: 0.10, dup: 0.02, ..Default::default() };
    let sim = exchange(link, 42, [9, 9], 20, 100_000);
    assert!(sim.conns[0].stats().fast_retransmits > 0);
}

#[test]
fn sequence_numbers_wrap() {
    let link = Link { latency_us: 10, jitter_us: 20, loss: 0.02, ..Default::default() };
    exchange(link, 3, [u32::MAX - 100, u32::MAX - 3], 30, 50_000);
}

#[test]
fn single_loss_is_repaired_by_fast_retransmit() {
    let mut sim = Sim::new(Config::default(), [0, 0], Link { latency_us: 10, ..Default::default() }, 1);
    let mut dropped = false;
    sim.filter = Some(Box::new(move |from, h: &Header, _| {
        let hit = from == 0 && h.kind == Kind::Data && h.seq == 5 && !dropped;
        dropped |= hit;
        hit
    }));
    let m = messages(5, 1, 200_000).pop().unwrap();
    let m = [m.clone(), vec![0xAB; 100_000]].concat();
    sim.conns[0].send(m.clone());
    sim.run([0, 1], 10_000_000);
    assert_eq!(sim.got[1][0], m);
    let s = sim.conns[0].stats();
    assert_eq!((s.fast_retransmits, s.retransmits, s.timeouts), (1, 1, 0), "{s:?}");
}

#[test]
fn lost_tail_frame_is_repaired_by_timeout() {
    // The last frame of the only message: no frames after it to SACK.
    let mut sim = Sim::new(Config::default(), [0, 0], Link { latency_us: 10, ..Default::default() }, 1);
    let mut dropped = false;
    sim.filter = Some(Box::new(move |from, h: &Header, _| {
        let hit = from == 0 && h.kind == Kind::Data && h.flags & super::proto::FLAG_END != 0 && !dropped;
        dropped |= hit;
        hit
    }));
    sim.conns[0].send(vec![7u8; 10_000]);
    sim.run([0, 1], 10_000_000);
    let s = sim.conns[0].stats();
    assert_eq!((s.timeouts, s.retransmits), (1, 1), "{s:?}");
}

#[test]
fn blackout_backs_off_and_recovers() {
    let link = Link { latency_us: 10, blackout: Some((100, 20_000)), ..Default::default() };
    let sim = exchange(link, 8, [1, 2], 10, 100_000);
    let s = sim.conns[0].stats();
    assert!(s.timeouts >= 2, "{s:?}");
    // Exponential backoff: far fewer timeouts than 20 ms / 1 ms.
    assert!(s.timeouts < 12, "{s:?}");
}

#[test]
fn slow_receiver_pushes_back_and_resumes() {
    let cfg = Config::default();
    let mut sim = Sim::new(cfg.clone(), [0, 0], Link { latency_us: 10, ..Default::default() }, 1);
    sim.take[1] = false; // b's application doesn't read
    let msgs = messages(9, 200, 20_000);
    for m in &msgs {
        sim.conns[0].send(m.clone());
    }
    for _ in 0..20_000 {
        sim.step();
        assert!(sim.conns[0].in_flight() <= cfg.rcv_window as u32 + 1);
    }
    // Stalled: b holds about a window of unread frames, plus a few persist
    // probes (backing off: ~10 in 100 ms, not one per round trip).
    let s = sim.conns[1].stats().clone();
    assert!(s.data_received <= cfg.rcv_window as u64 + 64 + 20, "{s:?}");
    assert!(s.messages_received < 200, "{s:?}");
    assert_eq!(s.out_of_window, 0, "{s:?}");
    sim.take[1] = true;
    sim.run([0, 200], 60_000_000);
    assert!(sim.got[1] == msgs);
}

#[test]
fn a_stall_is_a_spurious_timeout_and_undone() {
    // Both directions stall for 3 ms in the middle of a 4 MB message:
    // RTOs fire, but every frame was only late. Only the oldest frame is
    // resent (once per timeout), the window comes back, and the RTO grows
    // to cover the stall.
    let mut sim = Sim::new(Config::default(), [0, 0], Link { latency_us: 10, hold: Some((40, 3040)), ..Default::default() }, 1);
    let m: Vec<u8> = (0..4_000_000u32).map(|i| (i * 7) as u8).collect();
    sim.conns[0].send(m.clone());
    while sim.now < 40 {
        sim.step();
    }
    let cwnd = sim.conns[0].cwnd();
    while sim.conns[0].stats().spurious_timeouts == 0 && sim.now < 1_000_000 {
        sim.step();
    }
    assert!(sim.conns[0].current_rto() >= 3000, "rto {} after the stall", sim.conns[0].current_rto());
    assert!(sim.conns[0].cwnd() >= cwnd, "window restored: {} < {cwnd}", sim.conns[0].cwnd());
    sim.run([0, 1], 10_000_000);
    assert!(sim.got[1][0] == m);
    let s = sim.conns[0].stats();
    assert!(s.timeouts >= 1, "{s:?}");
    assert_eq!(s.spurious_timeouts, 1, "{s:?}");
    assert_eq!(s.retransmits, s.timeouts, "only the oldest frame, once per timeout: {s:?}");
    assert!(sim.conns[1].stats().duplicates <= s.timeouts, "{:?}", sim.conns[1].stats());
}

#[test]
fn a_real_loss_after_a_timeout_resends_the_rest() {
    // a's data sent in [40, 3040) is lost (acks still flow): after the
    // timeout only the resent oldest frame comes back, so the rest of what
    // was in flight is resent too.
    let mut sim = Sim::new(Config::default(), [0, 0], Link { latency_us: 10, ..Default::default() }, 1);
    sim.filter = Some(Box::new(|from, h: &Header, now| from == 0 && h.kind == Kind::Data && (40..3040).contains(&now)));
    let m: Vec<u8> = (0..4_000_000u32).map(|i| (i * 13) as u8).collect();
    sim.conns[0].send(m.clone());
    sim.run([0, 1], 10_000_000);
    assert!(sim.got[1][0] == m);
    let s = sim.conns[0].stats();
    assert_eq!(s.spurious_timeouts, 0, "{s:?}");
    assert!(s.retransmits > s.timeouts, "{s:?}");
}
