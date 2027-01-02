//! Schemas 4 and 6. At most sixteen independent actor operations per flight.
//! Once transmission begins an incomplete flight is uncertain. Replay only
//! identical actor / delivery / payload triples after resolving the route.
use crate::{connect, proxy::{Failure, Identity}};
use std::{io::{Read, Write}, net::{SocketAddr, TcpStream}};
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
        Self::negotiate(addr, id, owner, term, 4)
    }

    fn negotiate(addr: SocketAddr, id: Identity, owner: u64, term: u64, schema: u64)
        -> Result<Self, Failure>
    {
        if !(1..=5).contains(&owner) || term == 0 { return Err(Failure::Invalid); }
        let mut io = connect(addr, format!("voter-{owner}.test"), id.ca, id.leaf, id.key)
            .map_err(|_| Failure::Unavailable)?;
        let offer = Offer { min: 2, max: 2, schema };
        offer.write(&mut io).map_err(|_| Failure::Unavailable)?;
        if Offer::read(&mut io).ok() != Some(offer) { return Err(Failure::Invalid); }
        Ok(Self { io: Some(io), owner, term })
    }

    /// Inputs are (actor, sequence, value). Results are returned in input order.
    pub fn send(&mut self, items: &[(u64,u64,u64)], deadline_ms: u64) -> Result<Vec<Kind>, Failure> {
        self.exchange(items, None, deadline_ms)
    }

    fn exchange(&mut self, items: &[(u64,u64,u64)], generations: Option<&[u64]>, deadline_ms: u64)
        -> Result<Vec<Kind>, Failure>
    {
        let packet = encode(self.owner, self.term, items, generations, deadline_ms)?;
        let mut io = self.io.take().ok_or(Failure::Unavailable)?;
        io.write_all(&packet).and_then(|_| io.flush()).map_err(|_| Failure::Uncertain)?;
        let results = receipts(&mut io, self.owner, self.term, items, generations)?;
        if !results.contains(&Kind::Stale) { self.io = Some(io); }
        Ok(results)
    }
}

/// Schema 6, for generation-fenced actors 264..=279. Each receipt starts
/// with the echoed big-endian generation followed by an ordinary empty frame.
/// The wrapper prevents accidental reuse of a negotiated schema 4 stream.
pub struct MobilePipeline(Pipeline);

impl MobilePipeline {
    pub fn open(addr: SocketAddr, id: Identity, owner: u64, term: u64) -> Result<Self, Failure> {
        Pipeline::negotiate(addr, id, owner, term, 6).map(Self)
    }

    /// Exactly one generation per (actor, sequence, value), in input order.
    pub fn send(&mut self, items: &[(u64,u64,u64)], generations: &[u64], deadline_ms: u64)
        -> Result<Vec<Kind>, Failure>
    {
        self.0.exchange(items, Some(generations), deadline_ms)
    }
}

fn encode(owner: u64, term: u64, items: &[(u64,u64,u64)], generations: Option<&[u64]>,
          deadline_ms: u64) -> Result<Vec<u8>, Failure> {
    if !(1..=16).contains(&items.len()) || deadline_ms == 0 ||
        generations.is_some_and(|g| g.len() != items.len() || g.contains(&0)) {
        return Err(Failure::Invalid);
    }
    let schema = if generations.is_some() { 6 } else { 4 };
    let mut packet = vec![items.len() as u8];
    for (i, &(actor, correlation, value)) in items.iter().enumerate() {
        let range = if schema == 6 { 264..280 } else { 4..264 };
        if !range.contains(&actor) || correlation == 0 || items[..i].iter().any(|x| x.0 == actor) {
            return Err(Failure::Invalid);
        }
        let mut payload = value.to_be_bytes().to_vec();
        if let Some(gs) = generations { payload.extend(gs[i].to_be_bytes()); }
        Request { cancel: false, deadline_ms, frame: Frame {
            kind: Kind::Send, schema, actor, sender: 2, correlation,
            incarnation: owner, epoch: term, payload,
        }}.write(schema, &mut packet).map_err(|_| Failure::Invalid)?;
    }
    Ok(packet)
}

fn receipts(mut io: impl Read, owner: u64, term: u64, items: &[(u64,u64,u64)],
            generations: Option<&[u64]>) -> Result<Vec<Kind>, Failure> {
    let schema = if generations.is_some() { 6 } else { 4 };
    let mut results = vec![None; items.len()];
    for _ in items {
        let mut generation = [0;8];
        if schema == 6 { io.read_exact(&mut generation).map_err(|_| Failure::Uncertain)?; }
        let f = Frame::read(&mut io).map_err(|_| Failure::Uncertain)?;
        let index = items.iter().position(|x| (x.0,x.1)==(f.actor,f.correlation))
            .ok_or(Failure::Uncertain)?;
        if generations.is_some_and(|gs| gs[index] != u64::from_be_bytes(generation))
            || f.schema != schema || f.sender != 2 || f.epoch != term || f.incarnation != owner
            || !f.payload.is_empty() || !matches!(f.kind, Kind::Full | Kind::Stale | Kind::Processed)
            || results[index].replace(f.kind).is_some() {
            return Err(Failure::Uncertain);
        }
    }
    Ok(results.into_iter().flatten().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generation_preflight_rejects_aliases_and_malformed_vectors() {
        let item = (264,1,11);
        for bad in [&[][..], &[0], &[1,2]] {
            assert_eq!(encode(1,2,&[item],Some(bad),3), Err(Failure::Invalid));
        }
        assert!(encode(1,2,&[item,item],Some(&[1,1]),3).is_err());
        assert!(encode(1,2,&[item],None,3).is_err());
        assert!(encode(1,2,&[(263,1,11)],Some(&[1]),3).is_err());
        let packet = encode(1,2,&[item],Some(&[5]),3).unwrap();
        assert_eq!(packet[0],1);
        let r = Request::read(6,&packet[1..]).unwrap();
        assert_eq!(r.frame.payload,[11u64.to_be_bytes(),5u64.to_be_bytes()].concat());
    }

    #[test]
    fn generation_receipts_allow_permutations_but_deny_replay() {
        let items = [(264,2,10),(279,2,20)];
        let parse = |input: &[u8]| receipts(input,1,2,&items,Some(&[7,3]));
        let response = |actor, generation:u64, kind| {
            let mut buf = generation.to_be_bytes().to_vec();
            Frame { actor, kind, schema:6, correlation:2, sender:2,
                    incarnation:1, epoch:2, payload:vec![] }.write(&mut buf).unwrap();
            buf
        };
        let a = response(264,7,Kind::Processed);
        let b = response(279,3,Kind::Full);
        let ok = [b.clone(),a.clone()].concat();
        assert_eq!(parse(&ok),Ok(vec![Kind::Processed,Kind::Full]));
        for prefix in 0..ok.len() { assert_eq!(parse(&ok[..prefix]),Err(Failure::Uncertain)); }
        for wrong in [b.clone(), response(264,5,Kind::Processed), response(264,7,Kind::Admitted)] {
            assert_eq!(parse(&[b.clone(),wrong].concat()),Err(Failure::Uncertain));
        }
    }
}
