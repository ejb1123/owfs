//! Reliability for one owx connection, both directions, as a pure state
//! machine (no sockets, no clock): the caller feeds received frames and the
//! time in microseconds, and pulls frames to send into its own buffer (a UMEM
//! frame on AF_XDP), messages that arrived, and the next deadline.
//!
//! Selective repeat (docs/design-afxdp.md): cumulative ack + 32-frame SACK
//! bitmap; a hole with `dup_thresh` SACKed frames above it is retransmitted at
//! once (fast retransmit), anything else on RTO (RFC 6298 estimator, Karn's
//! rule, exponential backoff). A timeout resends only the oldest frame and
//! waits for the next ack to tell a real loss from a late one (F-RTO, RFC
//! 5682, SACK variant): if frames sent before the timeout and never resent
//! are acknowledged, the timeout was spurious (the peer or the path stalled)
//! and the congestion window comes back, the RTO grows to cover the delay
//! seen (Eifel response, RFC 4015) and nothing else is resent; otherwise
//! every unacknowledged frame of before the timeout is resent. Window in frames: AIMD (start `init_cwnd`,
//! +1 per round trip, halved once per loss episode), capped by the peer's
//! advertised `win`. Acks ride on reverse DATA; otherwise a pure ACK goes
//! after `ack_every` frames, after `ack_delay_us`, or at once on anything out
//! of order or duplicated.

use super::proto::{seq_lt, Header, Kind, FLAG_END, HEADER_LEN};
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct Config {
    /// Payload bytes per frame: MTU − ipv4 (20) − udp (8) − owx (24).
    pub mtu_payload: usize,
    /// Frames the receiver buffers past its cumulative ack.
    pub rcv_window: u16,
    pub init_cwnd: u32,
    pub max_cwnd: u32,
    pub min_rto_us: u64,
    pub max_rto_us: u64,
    pub ack_every: u32,
    pub ack_delay_us: u64,
    pub dup_thresh: u32,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            mtu_payload: 1500 - 20 - 8 - HEADER_LEN,
            rcv_window: 512,
            init_cwnd: 64,
            max_cwnd: 4096,
            min_rto_us: 200,
            max_rto_us: 200_000,
            ack_every: 16,
            ack_delay_us: 50,
            dup_thresh: 3,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub data_sent: u64,
    pub retransmits: u64,
    pub fast_retransmits: u64,
    pub timeouts: u64,
    /// Timeouts found spurious (F-RTO) and undone.
    pub spurious_timeouts: u64,
    pub acks_sent: u64,
    pub data_received: u64,
    pub duplicates: u64,
    pub out_of_window: u64,
    pub messages_received: u64,
}

/// A frame in flight: a slice of a queued message.
struct Sent {
    msg: Arc<[u8]>,
    off: usize,
    len: usize,
    end: bool,
    sent_at: u64,
    retransmitted: bool,
    sacked: bool,
    /// Declared lost and waiting in `retx` to be sent again.
    lost: bool,
}

/// A timeout waiting for the next ack to show whether it was spurious.
struct Frto {
    /// `next_seq` at the first timeout: frames before it were in flight.
    mark: u32,
    /// When the oldest frame was first sent (before resending it).
    first_sent: u64,
    /// Congestion state to restore if the timeout was spurious.
    cwnd: u32,
    cwnd_acc: u32,
    recover: Option<u32>,
}

pub struct Conn {
    cfg: Config,
    conn: u32,
    // Sending.
    queue: VecDeque<(Arc<[u8]>, usize)>,
    inflight: VecDeque<Sent>, // frame `una + i`
    una: u32,
    next_seq: u32,
    cwnd: u32,
    cwnd_acc: u32,
    /// In a loss episode until `una` passes this (one halving per episode).
    recover: Option<u32>,
    peer_win: u32,
    srtt: Option<u64>,
    rttvar: u64,
    rto: u64,
    backoff: u32,
    rto_deadline: Option<u64>,
    frto: Option<Frto>,
    retx: VecDeque<u32>,
    /// The persist timer fired while the peer's window was shut: one probe
    /// frame may go.
    probe: bool,
    // Receiving.
    rcv_next: u32,
    ooo: VecDeque<Option<(Vec<u8>, bool)>>, // frame `rcv_next + i`
    cur: Vec<u8>,
    cur_frames: u32,
    delivered: VecDeque<(Vec<u8>, u32)>,
    undelivered_frames: u32,
    ack_pending: u32,
    ack_deadline: Option<u64>,
    ack_now: bool,
    last_adv_win: u16,
    stats: Stats,
}

impl Conn {
    /// `local_isn`: our first sequence number; `peer_isn`: the peer's (both
    /// come from the handshake).
    pub fn new(cfg: Config, conn: u32, local_isn: u32, peer_isn: u32) -> Conn {
        assert!(cfg.mtu_payload > 0 && cfg.mtu_payload <= u16::MAX as usize);
        let rto = cfg.min_rto_us.max(1000);
        Conn {
            conn,
            queue: VecDeque::new(),
            inflight: VecDeque::new(),
            una: local_isn,
            next_seq: local_isn,
            cwnd: cfg.init_cwnd.max(2),
            cwnd_acc: 0,
            recover: None,
            peer_win: cfg.rcv_window as u32,
            srtt: None,
            rttvar: 0,
            rto,
            backoff: 0,
            rto_deadline: None,
            frto: None,
            retx: VecDeque::new(),
            probe: false,
            rcv_next: peer_isn,
            ooo: VecDeque::new(),
            cur: Vec::new(),
            cur_frames: 0,
            delivered: VecDeque::new(),
            undelivered_frames: 0,
            ack_pending: 0,
            ack_deadline: None,
            ack_now: false,
            last_adv_win: cfg.rcv_window,
            stats: Stats::default(),
            cfg,
        }
    }

    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    pub fn cwnd(&self) -> u32 {
        self.cwnd
    }

    /// Frames sent and not yet cumulatively acknowledged.
    pub fn in_flight(&self) -> u32 {
        self.next_seq.wrapping_sub(self.una)
    }

    /// Nothing queued, in flight or owed to the peer.
    pub fn idle(&self) -> bool {
        self.queue.is_empty() && self.inflight.is_empty() && self.ack_pending == 0 && !self.ack_now
    }

    /// Send a pure ACK at the next `poll_transmit` (keepalive: tells an
    /// idle peer we're still here).
    pub fn ack_soon(&mut self) {
        self.ack_now = true;
    }

    /// Queue one message (a request or a response) for sending.
    pub fn send(&mut self, msg: impl Into<Arc<[u8]>>) {
        let msg = msg.into();
        assert!(!msg.is_empty(), "owx messages are never empty");
        self.queue.push_back((msg, 0));
    }

    /// A message that arrived complete and in order.
    pub fn recv(&mut self) -> Option<Vec<u8>> {
        let (m, frames) = self.delivered.pop_front()?;
        self.undelivered_frames -= frames;
        // The window reopened past half: tell the sender now.
        let half = self.cfg.rcv_window / 2;
        if self.last_adv_win < half && self.adv_win() >= half {
            self.ack_now = true;
        }
        Some(m)
    }

    /// Earliest time `on_timeout` has something to do.
    pub fn next_timeout(&self) -> Option<u64> {
        match (self.rto_deadline, self.ack_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub fn on_timeout(&mut self, now: u64) {
        if self.ack_deadline.is_some_and(|d| d <= now) {
            self.ack_now = true;
        }
        if self.rto_deadline.is_some_and(|d| d <= now) {
            if self.inflight.is_empty() {
                // Persist timer: the peer's window is shut and we have data.
                self.rto_deadline = None;
                if self.peer_win == 0 && !self.queue.is_empty() {
                    self.probe = true;
                    self.backoff = (self.backoff + 1).min(16);
                }
                return;
            }
            self.stats.timeouts += 1;
            // Resend only the oldest frame; the next ack decides about the
            // rest (on_ack). A repeated timeout keeps the first one's state.
            let head = &mut self.inflight[0];
            if self.frto.is_none() {
                self.frto = Some(Frto { mark: self.next_seq, first_sent: head.sent_at, cwnd: self.cwnd, cwnd_acc: self.cwnd_acc, recover: self.recover });
                self.cwnd = (self.cwnd / 2).max(2);
                self.cwnd_acc = 0;
                self.recover = Some(self.next_seq);
            }
            if !head.lost {
                head.lost = true;
                self.retx.push_back(self.una);
            }
            self.backoff = (self.backoff + 1).min(16);
            self.rto_deadline = Some(now + self.current_rto());
        }
    }

    /// One received frame (already decoded) of this connection.
    pub fn on_frame(&mut self, h: &Header, payload: &[u8], now: u64) {
        match h.kind {
            Kind::Data => {
                self.on_ack(h.ack, h.sack, h.win, now);
                self.on_data(h.seq, h.flags & FLAG_END != 0, payload, now);
            }
            Kind::Ack => self.on_ack(h.ack, h.sack, h.win, now),
            _ => {}
        }
    }

    /// Write the next frame to send (header + payload) into `buf`, which
    /// must hold `HEADER_LEN + mtu_payload`; returns its length.
    pub fn poll_transmit(&mut self, now: u64, buf: &mut [u8]) -> Option<usize> {
        if self.ack_deadline.is_some_and(|d| d <= now) {
            self.ack_now = true;
        }
        // 1. Retransmissions (they replace frames already counted in flight).
        while let Some(seq) = self.retx.pop_front() {
            if seq_lt(seq, self.una) {
                continue;
            }
            let i = seq.wrapping_sub(self.una) as usize;
            let Some(s) = self.inflight.get_mut(i) else { continue };
            if s.sacked || !s.lost {
                continue;
            }
            s.lost = false;
            s.retransmitted = true;
            s.sent_at = now;
            let (msg, off, len, end) = (s.msg.clone(), s.off, s.len, s.end);
            self.stats.retransmits += 1;
            return Some(self.write_data(seq, &msg[off..off + len], end, now, buf));
        }
        // 2. New data, within the congestion and the peer's window. When the
        //    peer's window is shut, one probe frame per persist timeout
        //    (backing off while it stays shut), so its window update can't
        //    be lost for good.
        let limit = self.cwnd.min(self.peer_win.max(self.probe as u32));
        if self.peer_win == 0 && self.inflight.is_empty() && !self.queue.is_empty() && !self.probe && self.rto_deadline.is_none() {
            self.rto_deadline = Some(now + self.current_rto());
        }
        if self.in_flight() < limit {
            if let Some((msg, off)) = self.queue.front_mut() {
                let msg = msg.clone();
                let start = *off;
                let len = (msg.len() - start).min(self.cfg.mtu_payload);
                let end = start + len == msg.len();
                if end {
                    self.queue.pop_front();
                } else {
                    *off += len;
                }
                self.probe = false;
                let seq = self.next_seq;
                self.next_seq = seq.wrapping_add(1);
                self.inflight.push_back(Sent { msg: msg.clone(), off: start, len, end, sent_at: now, retransmitted: false, sacked: false, lost: false });
                if self.rto_deadline.is_none() {
                    self.rto_deadline = Some(now + self.current_rto());
                }
                self.stats.data_sent += 1;
                return Some(self.write_data(seq, &msg[start..start + len], end, now, buf));
            }
        }
        // 3. A pure ACK, when one is owed.
        if self.ack_now || self.ack_pending >= self.cfg.ack_every {
            let h = self.header(Kind::Ack, 0, self.next_seq, 0);
            h.encode(buf);
            self.acked();
            self.stats.acks_sent += 1;
            return Some(HEADER_LEN);
        }
        None
    }

    fn write_data(&mut self, seq: u32, payload: &[u8], end: bool, _now: u64, buf: &mut [u8]) -> usize {
        let h = self.header(Kind::Data, if end { FLAG_END } else { 0 }, seq, payload.len() as u16);
        h.encode(buf);
        buf[HEADER_LEN..HEADER_LEN + payload.len()].copy_from_slice(payload);
        self.acked(); // piggybacked
        HEADER_LEN + payload.len()
    }

    fn header(&mut self, kind: Kind, flags: u8, seq: u32, len: u16) -> Header {
        let win = self.adv_win();
        self.last_adv_win = win;
        Header { flags, kind, conn: self.conn, seq, ack: self.rcv_next, sack: self.sack_bits(), len, win }
    }

    fn acked(&mut self) {
        self.ack_pending = 0;
        self.ack_deadline = None;
        self.ack_now = false;
    }

    /// Free frames past our cumulative ack: the buffer less what arrived
    /// but the application hasn't taken yet (backpressure). Frames of the
    /// message being reassembled don't count: a message larger than the
    /// window must still be able to complete.
    fn adv_win(&self) -> u16 {
        (self.cfg.rcv_window as u32).saturating_sub(self.undelivered_frames) as u16
    }

    fn sack_bits(&self) -> u32 {
        let mut bits = 0u32;
        for i in 0..32usize {
            if matches!(self.ooo.get(i + 1), Some(Some(_))) {
                bits |= 1 << i;
            }
        }
        bits
    }

    pub(crate) fn current_rto(&self) -> u64 {
        (self.rto << self.backoff).min(self.cfg.max_rto_us)
    }

    fn on_ack(&mut self, ack: u32, sack: u32, win: u16, now: u64) {
        self.peer_win = win as u32;
        // F-RTO: frames sent before the timeout, never resent, newly acked.
        let mut late_originals = false;
        let progress = seq_lt(self.una, ack) && !seq_lt(self.next_seq, ack);
        // Cumulative part: only acks in (una, next_seq] move anything.
        if progress {
            let n = ack.wrapping_sub(self.una);
            let mut sample = None;
            for i in 0..n {
                let s = self.inflight.pop_front().expect("in flight");
                if !s.retransmitted {
                    sample = Some(now.saturating_sub(s.sent_at)); // Karn: never from retransmissions
                    if !s.sacked && self.frto.as_ref().is_some_and(|f| seq_lt(self.una.wrapping_add(i), f.mark)) {
                        late_originals = true;
                    }
                }
            }
            self.una = ack;
            if let Some(r) = sample {
                self.rtt_sample(r);
            }
            if self.recover.is_some_and(|r| !seq_lt(self.una, r)) {
                self.recover = None;
            }
            if self.recover.is_none() {
                // +1 frame per window's worth of acks: +1 per round trip.
                self.cwnd_acc += n;
                while self.cwnd_acc >= self.cwnd {
                    self.cwnd_acc -= self.cwnd;
                    self.cwnd = (self.cwnd + 1).min(self.cfg.max_cwnd);
                }
            }
            if win > 0 {
                self.backoff = 0; // (a probe's ack into a shut window keeps the persist backoff)
            }
            self.rto_deadline = if self.inflight.is_empty() { None } else { Some(now + self.current_rto()) };
        }
        // Selective part: frame ack + 1 + i arrived.
        if sack != 0 && !seq_lt(ack, self.una) {
            let base = ack.wrapping_sub(self.una) as usize + 1;
            let (una, mark) = (self.una, self.frto.as_ref().map(|f| f.mark));
            for i in 0..32usize {
                if sack & (1 << i) != 0 {
                    if let Some(s) = self.inflight.get_mut(base + i) {
                        if !s.sacked && !s.retransmitted && mark.is_some_and(|m| seq_lt(una.wrapping_add((base + i) as u32), m)) {
                            late_originals = true;
                        }
                        s.sacked = true;
                    }
                }
            }
        }
        if let Some(f) = self.frto.take() {
            if late_originals {
                self.undo_timeout(f, now);
            } else if progress {
                // Only the resent frame came back: the rest of what was in
                // flight at the timeout is lost too.
                let una = self.una;
                for (i, s) in self.inflight.iter_mut().enumerate() {
                    let seq = una.wrapping_add(i as u32);
                    if seq_lt(seq, f.mark) && !s.sacked && !s.lost && !s.retransmitted {
                        s.lost = true;
                        self.retx.push_back(seq);
                    }
                }
            } else {
                self.frto = Some(f); // no news yet
            }
        }
        // A hole with dup_thresh SACKed frames above it is lost.
        let (una, thresh) = (self.una, self.cfg.dup_thresh);
        let mut above = 0u32;
        let mut newly = 0u64;
        for (i, s) in self.inflight.iter_mut().enumerate().rev() {
            if s.sacked {
                above += 1;
            } else if above >= thresh && !s.lost && !s.retransmitted {
                s.lost = true;
                self.retx.push_back(una.wrapping_add(i as u32));
                newly += 1;
            }
        }
        if newly > 0 {
            self.stats.fast_retransmits += newly;
            if self.recover.is_none() {
                self.cwnd = (self.cwnd / 2).max(2);
                self.cwnd_acc = 0;
                self.recover = Some(self.next_seq);
            }
        }
    }

    /// The timeout was spurious: the frames were late, not lost.
    fn undo_timeout(&mut self, f: Frto, now: u64) {
        self.stats.spurious_timeouts += 1;
        self.cwnd = f.cwnd;
        self.cwnd_acc = f.cwnd_acc;
        self.recover = f.recover;
        self.backoff = 0;
        // Eifel response: the estimator must cover the delay just seen.
        let r = now.saturating_sub(f.first_sent);
        let srtt = self.srtt.unwrap_or(r).max(r);
        self.srtt = Some(srtt);
        self.rttvar = self.rttvar.max(r / 2);
        self.rto = (srtt + 4 * self.rttvar).clamp(self.cfg.min_rto_us, self.cfg.max_rto_us);
        if !self.inflight.is_empty() {
            self.rto_deadline = Some(now + self.current_rto());
        }
    }

    fn rtt_sample(&mut self, r: u64) {
        match self.srtt {
            None => {
                self.srtt = Some(r);
                self.rttvar = r / 2;
            }
            Some(s) => {
                self.rttvar = (3 * self.rttvar + s.abs_diff(r)) / 4;
                self.srtt = Some((7 * s + r) / 8);
            }
        }
        self.rto = (self.srtt.unwrap() + 4 * self.rttvar).clamp(self.cfg.min_rto_us, self.cfg.max_rto_us);
    }

    /// The next in-order frame: onto the message being reassembled.
    fn append(&mut self, payload: &[u8], end: bool) {
        self.rcv_next = self.rcv_next.wrapping_add(1);
        self.cur.extend_from_slice(payload);
        self.cur_frames += 1;
        if end {
            let m = std::mem::take(&mut self.cur);
            self.delivered.push_back((m, self.cur_frames));
            self.undelivered_frames += self.cur_frames;
            self.cur_frames = 0;
            self.stats.messages_received += 1;
        }
    }

    fn on_data(&mut self, seq: u32, end: bool, payload: &[u8], now: u64) {
        if seq_lt(seq, self.rcv_next) {
            self.stats.duplicates += 1;
            self.ack_now = true; // our ack got lost: repeat it
            return;
        }
        let off = seq.wrapping_sub(self.rcv_next) as usize;
        if off >= self.cfg.rcv_window as usize {
            self.stats.out_of_window += 1;
            self.ack_now = true;
            return;
        }
        if off == 0 && self.ooo.is_empty() {
            // In order with nothing buffered after it (the common case):
            // straight into the message, no copy into `ooo`.
            self.stats.data_received += 1;
            self.append(payload, end);
        } else {
            if self.ooo.len() <= off {
                self.ooo.resize_with(off + 1, || None);
            }
            if self.ooo[off].is_some() {
                self.stats.duplicates += 1;
                self.ack_now = true;
                return;
            }
            self.stats.data_received += 1;
            self.ooo[off] = Some((payload.to_vec(), end));
            if off != 0 {
                self.ack_now = true; // out of order: SACK it right away
            }
            let mut advanced = 0;
            while let Some(Some(_)) = self.ooo.front() {
                let (p, end) = self.ooo.pop_front().unwrap().unwrap();
                self.append(&p, end);
                advanced += 1;
            }
            if advanced > 1 {
                self.ack_now = true; // a hole was filled: let the sender leave recovery
            }
        }
        self.ack_pending += 1;
        if self.ack_deadline.is_none() {
            self.ack_deadline = Some(now + self.cfg.ack_delay_us);
        }
    }
}
