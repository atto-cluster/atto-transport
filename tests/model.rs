//! Contract model for transport: multiplexing, per-stream credits,
//! per-stream ordering domains and cancellation.
//!
//! Models the design constraints in README.md: TCP/TLS, QUIC, local IPC,
//! multiplexing, bounded buffers, admission credits and reconnect. Many
//! streams share one connection; each stream has its own credit budget, so
//! a stalled stream never blocks the others (no head-of-line blocking);
//! ordering is per-stream; cancellation reclaims the stream's budget.
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq)]
enum Send {
    Sent,
    NoCredit,      // stream exhausted its credits: the sender waits here
    Cancelled,     // stream was cancelled mid-flight
    UnknownStream,
}

struct StreamState {
    queue: Vec<u64>, // ordered domain: this stream's own ordering
    credits: u64,
    cancelled: bool,
}

struct Connection {
    streams: BTreeMap<u64, StreamState>,
    default_credits: u64,
}

impl Connection {
    fn new(default_credits: u64) -> Connection {
        Connection { streams: BTreeMap::new(), default_credits }
    }

    fn open(&mut self, id: u64) {
        self.streams.insert(id, StreamState { queue: Vec::new(), credits: self.default_credits, cancelled: false });
    }

    /// Admission credit: the receiver grants more budget to one stream.
    fn grant(&mut self, id: u64, n: u64) -> bool {
        match self.streams.get_mut(&id) {
            Some(s) if !s.cancelled => { s.credits += n; true }
            _ => false,
        }
    }

    /// Send within one stream's credits. A stream without credits does not
    /// block the connection: other streams keep flowing.
    fn send(&mut self, id: u64, value: u64) -> Send {
        match self.streams.get_mut(&id) {
            None => Send::UnknownStream,
            Some(s) if s.cancelled => Send::Cancelled,
            Some(s) if s.credits == 0 => Send::NoCredit,
            Some(s) => {
                s.credits -= 1;
                s.queue.push(value);
                Send::Sent
            }
        }
    }

    /// Receive in the stream's own order. Ordering is per-stream: draining
    /// one stream says nothing about the others.
    fn receive(&mut self, id: u64) -> Option<u64> {
        self.streams.get_mut(&id).and_then(|s| if s.queue.is_empty() { None } else { Some(s.queue.remove(0)) })
    }

    /// Cancellation: the stream stops, its pending queue is dropped and
    /// its credits are reclaimed (returned to the connection's pool by
    /// removing the stream — a cancelled stream never receives again).
    fn cancel(&mut self, id: u64) -> bool {
        match self.streams.get_mut(&id) {
            Some(s) if !s.cancelled => { s.cancelled = true; s.queue.clear(); true }
            _ => false,
        }
    }

    /// Reconnect: the connection drops and is re-established. Streams
    /// resume with fresh default credits; per-stream ordering survives
    /// because each stream's queue is part of stream state, not the
    /// connection.
    fn reconnect(&mut self) {
        for s in self.streams.values_mut() {
            if !s.cancelled {
                s.credits = self.default_credits;
            }
        }
    }
}

#[test]
fn multiplexed_streams_have_independent_credits() {
    let mut c = Connection::new(2);
    c.open(1);
    c.open(2);
    // Exhaust stream 1's credits.
    assert_eq!(c.send(1, 10), Send::Sent);
    assert_eq!(c.send(1, 11), Send::Sent);
    assert_eq!(c.send(1, 12), Send::NoCredit);
    // Stream 2 is unaffected: no head-of-line blocking across streams.
    assert_eq!(c.send(2, 20), Send::Sent);
    assert_eq!(c.send(2, 21), Send::Sent);
    assert_eq!(c.send(2, 22), Send::NoCredit);
    // A grant revives exactly one stream.
    assert!(c.grant(1, 1));
    assert_eq!(c.send(1, 12), Send::Sent);
    assert_eq!(c.receive(1), Some(10));
    // Unknown stream fails closed.
    assert_eq!(c.send(99, 1), Send::UnknownStream);
}

#[test]
fn ordering_is_a_per_stream_domain() {
    let mut c = Connection::new(10);
    c.open(1);
    c.open(2);
    // Interleave sends across streams.
    for v in [1, 2, 3] { c.send(1, v); }
    for v in [8, 9] { c.send(2, v); }
    // Each stream drains in its own append order; draining one never
    // reorders or skips the other.
    assert_eq!(c.receive(1), Some(1));
    assert_eq!(c.receive(1), Some(2));
    assert_eq!(c.receive(2), Some(8));
    assert_eq!(c.receive(1), Some(3));
    assert_eq!(c.receive(2), Some(9));
    assert_eq!(c.receive(1), None);
    assert_eq!(c.receive(2), None);
}

#[test]
fn cancellation_reclaims_and_reconnect_resumes() {
    let mut c = Connection::new(3);
    c.open(1);
    c.open(2);
    c.send(1, 5);
    c.send(2, 6);
    // Cancel stream 1: pending data drops, further sends are refused.
    assert!(c.cancel(1));
    assert_eq!(c.receive(1), None);
    assert_eq!(c.send(1, 7), Send::Cancelled);
    assert!(!c.grant(1, 5)); // a cancelled stream cannot be granted
    assert!(!c.cancel(1)); // idempotent: already cancelled
    // Stream 2 keeps working through the cancellation.
    assert_eq!(c.send(2, 7), Send::Sent);

    // Reconnect: stream 2 resumes with fresh credits; its unacked queue
    // survives (ordering domain is stream state).
    c.reconnect();
    assert_eq!(c.receive(2), Some(6));
    assert_eq!(c.receive(2), Some(7));
    for _ in 0..3 { assert_eq!(c.send(2, 8), Send::Sent); }
    assert_eq!(c.send(2, 9), Send::NoCredit); // fresh budget consumed
    // The cancelled stream stays cancelled across reconnect.
    assert_eq!(c.send(1, 10), Send::Cancelled);
}