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
