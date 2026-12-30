//! Single outstanding request per session, capped at eight authenticated routes.
//! No replay after the first write attempt. Callers own stable delivery IDs.
use super::*;
use atto_wire::{Frame, Kind, MAX};
type Session = StreamOwned<ClientConnection, TcpStream>;
pub struct Identity {
    pub ca: Vec<u8>,
    pub leaf: Vec<u8>,
    pub key: Vec<u8>,
}
pub struct Proxy {
    actor: u64,
    sender: u64,
    epoch: u64,
    incarnation: u64,
    id: Identity,
    routes: Vec<(SocketAddr, String, Option<Session>)>,
    next: usize,
}
#[derive(Debug, PartialEq)]
pub enum Failure {
    Invalid,
    Unavailable,
    Uncertain,
}
impl Proxy {
    pub fn new(actor: u64, sender: u64, id: Identity) -> Self {
        Self {
            actor,
            sender,
            id,
            epoch: 0,
            incarnation: 0,
            routes: vec![],
            next: 0,
        }
    }
    /// Only install routes supplied by trusted ownership resolution.
    pub fn install(
        &mut self,
        epoch: u64,
        incarnation: u64,
        endpoints: Vec<(SocketAddr, String)>,
    ) -> bool {
        if epoch <= self.epoch || incarnation == 0 || !(1..=8).contains(&endpoints.len()) {
            return false;
        }
        self.routes = endpoints.into_iter().map(|(a, n)| (a, n, None)).collect();
        self.epoch = epoch;
        self.incarnation = incarnation;
        self.next = 0;
        true
    }
    pub fn send(
        &mut self,
        schema: u64,
        correlation: u64,
        payload: Vec<u8>,
    ) -> std::result::Result<Kind, Failure> {
        if [self.actor, self.sender, schema, correlation].contains(&0) || payload.len() > MAX {
            return Err(Failure::Invalid);
        }
        let mut request = Frame {
            schema,
            correlation,
            payload,
            actor: self.actor,
            sender: self.sender,
            epoch: self.epoch,
            incarnation: self.incarnation,
            kind: Kind::Send,
        };
        for _ in 0..self.routes.len() {
            let i = self.next;
            self.next = (i + 1) % self.routes.len();
            let (addr, name, slot) = &mut self.routes[i];
            let Some(mut io) = slot.take().or_else(|| {
                connect(
                    *addr,
                    name.clone(),
                    self.id.ca.clone(),
                    self.id.leaf.clone(),
                    self.id.key.clone(),
                )
                .ok()
            }) else {
                continue;
            };
            let mut buf = Vec::with_capacity(54 + request.payload.len());
            request.write(&mut buf).map_err(|_| Failure::Invalid)?;
            use std::io::Write;
            io.write_all(&buf)
                .and_then(|_| io.flush())
                .map_err(|_| Failure::Uncertain)?;
            let reply = Frame::read(&mut io).map_err(|_| Failure::Uncertain)?;
            request.payload.clear();
            request.kind = reply.kind;
            if reply.kind == Kind::Send || reply != request {
                return Err(Failure::Uncertain);
            }
            if reply.kind == Kind::Stale {
                self.routes.clear()
            } else {
                *slot = Some(io)
            }
            return Ok(reply.kind);
        }
        Err(Failure::Unavailable)
    }
}

/// A v2-only connection pool. Never mix v1 frames and negotiated v2 requests
/// on the same TLS session. One schema per proxy.
pub struct CreditProxy {
    pool: Proxy,
    schema: u64,
}

impl CreditProxy {
    pub fn new(actor: u64, sender: u64, schema: u64, id: Identity) -> Self {
        Self { pool: Proxy::new(actor, sender, id), schema }
    }

    pub fn install(
        &mut self,
        epoch: u64,
        incarnation: u64,
        endpoints: Vec<(SocketAddr, String)>,
    ) -> bool {
        self.pool.install(epoch, incarnation, endpoints)
    }

    /// Send inline. The receiver enforces the absolute Unix millisecond deadline.
    /// After starting the request, never replay it implicitly on another route.
    pub fn send(
        &mut self,
        correlation: u64,
        delta: u64,
        deadline_ms: u64,
    ) -> std::result::Result<Kind, Failure> {
        self.send_to(self.pool.actor, correlation, delta, deadline_ms)
    }

    fn send_to(
        &mut self, actor: u64, correlation: u64, delta: u64, deadline_ms: u64,
    ) -> std::result::Result<Kind, Failure> {
        use wire_v2::v2::{Offer, Request};
        let p = &mut self.pool;
        if [correlation, deadline_ms, actor, p.sender, self.schema].contains(&0) {
            return Err(Failure::Invalid);
        }
        let request = Request {
            cancel: false,
            deadline_ms,
            frame: wire_v2::Frame {
                schema: self.schema,
                correlation,
                payload: delta.to_be_bytes().to_vec(),
                actor,
                sender: p.sender,
                epoch: p.epoch,
                incarnation: p.incarnation,
                kind: wire_v2::Kind::Send,
            },
        };
        let offer = Offer { min: 2, max: 2, schema: self.schema };
        for _ in 0..p.routes.len() {
            let index = p.next;
            p.next = (index + 1) % p.routes.len();
            let (addr, name, slot) = &mut p.routes[index];
            let Some(mut io) = slot.take().or_else(|| {
                let mut io = connect(
                    *addr, name.clone(), p.id.ca.clone(), p.id.leaf.clone(), p.id.key.clone()
                ).ok()?;
                offer.write(&mut io).ok()?;
                (Offer::read(&mut io).ok()? == offer).then_some(io)
            }) else {
                continue;
            };
            request.write(self.schema, &mut io).map_err(|_| Failure::Uncertain)?;
            let reply = wire_v2::Frame::read(&mut io).map_err(|_| Failure::Uncertain)?;
            let outcome = inline_result(request.frame, reply)?;
            if outcome == Kind::Stale {
                p.routes.clear();
            } else {
                *slot = Some(io);
            }
            return Ok(outcome);
        }
        Err(Failure::Unavailable)
    }
}

fn inline_result(
    mut expected: wire_v2::Frame,
    reply: wire_v2::Frame,
) -> std::result::Result<Kind, Failure> {
    expected.payload.clear();
    expected.kind = reply.kind;
    if expected != reply {
        return Err(Failure::Uncertain);
    }
    match reply.kind {
        wire_v2::Kind::Processed => Ok(Kind::Processed),
        wire_v2::Kind::Full => Ok(Kind::Full),
        wire_v2::Kind::Stale => Ok(Kind::Stale),
        _ => Err(Failure::Uncertain),
    }
}

#[test]
fn only_matching_terminal_inline_responses_are_valid() {
    let request = wire_v2::Frame {
        schema: 1, actor: 3, sender: 2, epoch: 9, incarnation: 4, correlation: 55,
        payload: 10u64.to_be_bytes().to_vec(), kind: wire_v2::Kind::Send,
    };
    let mut reply = request.clone();
    reply.payload.clear();
    reply.kind = wire_v2::Kind::Processed;
    assert_eq!(inline_result(request.clone(), reply.clone()), Ok(Kind::Processed));
    for index in 0..7 {
        let mut wrong = reply.clone();
        match index {
            0 => wrong.actor += 1,
            1 => wrong.sender += 1,
            2 => wrong.epoch += 1,
            3 => wrong.incarnation += 1,
            4 => wrong.correlation += 1,
            5 => wrong.schema += 1,
            _ => wrong.kind = wire_v2::Kind::Admitted,
        }
        assert_eq!(inline_result(request.clone(), wrong), Err(Failure::Uncertain));
    }
}

/// Sequential actor references on a common authenticated shard and schema.
/// A route change invalidates the whole shard. Only one request is outstanding.
pub struct ActorPool {
    allowed: Vec<u64>,
    session: CreditProxy,
    last: Vec<(SocketAddr, String)>,
}

impl ActorPool {
    pub fn new(mut actors: Vec<u64>, sender: u64, schema: u64, id: Identity)
        -> std::result::Result<Self, Failure>
    {
        if !(1..=4096).contains(&actors.len()) || actors.contains(&0) || sender == 0 || schema == 0 {
            return Err(Failure::Invalid);
        }
        actors.sort_unstable();
        actors.dedup();
        Ok(Self { session: CreditProxy::new(actors[0], sender, schema, id), allowed: actors, last: Vec::new() })
    }

    pub fn install(&mut self, epoch: u64, incarnation: u64, endpoints: Vec<(SocketAddr, String)>) -> bool {
        if !self.session.install(epoch, incarnation, endpoints.clone()) { return false; }
        self.last = endpoints;
        true
    }

    /// Use only after authenticated discovery confirms the owner again.
    /// A failed leadership transfer may leave the same owner and epoch.
    /// Never substitute another endpoint or roll back the term.
    pub fn revalidate(&mut self, epoch: u64, incarnation: u64, endpoints: &[(SocketAddr, String)]) -> bool {
        let p = &mut self.session.pool;
        if !p.routes.is_empty() || self.last.is_empty() || self.last != endpoints
            || epoch != p.epoch || incarnation != p.incarnation {
            return false;
        }
        p.routes = self.last.iter().map(|(a,n)| (*a, n.clone(), None)).collect();
        p.next = 0;
        true
    }

    pub fn send(&mut self, actor: u64, delivery: u64, value: u64, deadline_ms: u64)
        -> std::result::Result<Kind, Failure>
    {
        if self.allowed.binary_search(&actor).is_err() {
            return Err(Failure::Invalid);
        }
        self.session.send_to(actor, delivery, value, deadline_ms)
    }
}
