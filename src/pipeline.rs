//! Schema 4. At most sixteen independent actor operations per flight.
//! Once transmission begins an incomplete flight is uncertain. Replay only
//! identical actor / delivery / payload triples after resolving the route.
use crate::{connect, proxy::{Failure, Identity}};
use std::{io::Write, net::{SocketAddr, TcpStream}};
use rustls::{StreamOwned, ClientConnection};
use wire_v2::{Frame, v2::{Offer, Request}};
pub use wire_v2::Kind;

pub struct Pipeline {
    io: Option<StreamOwned<ClientConnection, TcpStream>>,
    owner: u64,
    term: u64,
}

impl Pipeline {
    pub fn open(addr: SocketAddr, id: Identity, owner: u64, term: u64)
        -> Result<Self, Failure>
    {
        if !(1..=5).contains(&owner) || term == 0 { return Err(Failure::Invalid); }
        let mut io = connect(addr, format!("voter-{owner}.test"), id.ca, id.leaf, id.key)
            .map_err(|_| Failure::Unavailable)?;
        let offer = Offer { min: 2, max: 2, schema: 4 };
        offer.write(&mut io).map_err(|_| Failure::Unavailable)?;
        if Offer::read(&mut io).ok() != Some(offer) { return Err(Failure::Invalid); }
        Ok(Self { io: Some(io), owner, term })
    }

    /// Inputs are (actor, sequence, value). Results are returned in input order.
    pub fn send(&mut self, items: &[(u64,u64,u64)], deadline_ms: u64) -> Result<Vec<Kind>, Failure> {
        if !(1..=16).contains(&items.len()) || deadline_ms == 0 { return Err(Failure::Invalid); }
        let mut packet = vec![items.len() as u8];
        for (i, &(actor, correlation, value)) in items.iter().enumerate() {
            if !(4..=263).contains(&actor) || correlation == 0 || items[..i].iter().any(|x| x.0 == actor) {
                return Err(Failure::Invalid);
            }
            Request { cancel: false, deadline_ms, frame: Frame {
                kind: Kind::Send, schema: 4, actor, sender: 2, correlation,
                incarnation: self.owner, epoch: self.term, payload: value.to_be_bytes().to_vec(),
            }}.write(4, &mut packet).map_err(|_| Failure::Invalid)?;
        }
        let mut io = self.io.take().ok_or(Failure::Unavailable)?;
        io.write_all(&packet).and_then(|_| io.flush()).map_err(|_| Failure::Uncertain)?;
        let mut results = vec![None; items.len()];
        for _ in items {
            let f = Frame::read(&mut io).map_err(|_| Failure::Uncertain)?;
            let index = items.iter().position(|x| (x.0,x.1)==(f.actor,f.correlation))
                .ok_or(Failure::Uncertain)?;
            if f.schema != 4 || f.sender != 2 || f.epoch != self.term || f.incarnation != self.owner
                || !f.payload.is_empty() || !matches!(f.kind, Kind::Full | Kind::Stale | Kind::Processed)
                || results[index].replace(f.kind).is_some() {
                return Err(Failure::Uncertain);
            }
        }
        let results: Vec<_> = results.into_iter().flatten().collect();
        if !results.contains(&Kind::Stale) { self.io = Some(io); }
        Ok(results)
    }
}
