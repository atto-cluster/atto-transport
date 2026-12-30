fn credentials() -> (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>) {
    use rcgen::*;
    let mut p = CertificateParams::default();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let root = KeyPair::generate().unwrap();
    let ca = p.self_signed(&root).unwrap();
    let leaf = |name: &str| {
        let k = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![name.to_string()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        let cert = p.signed_by(&k, &ca, &root).unwrap();
        (cert.der().to_vec(), k.serialize_der())
    };
    let (s, sk) = leaf("localhost");
    let (c, ck) = leaf("client.local");
    (ca.der().to_vec(), s, sk, c, ck)
}
use atto_transport::{
    proxy::{Failure, Identity, Proxy},
    Listener,
};
use atto_wire::{Frame, Kind};
use std::net::TcpListener;
#[test]
fn route_change_and_ambiguous_disconnect() {
    let (ca, s, sk, c, ck) = credentials();
    let tls = Listener::new(ca.clone(), s, sk, c.clone()).unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let routes = vec![(socket.local_addr().unwrap(), "localhost".to_string())];
    let task = std::thread::spawn(move || {
        let accept = || tls.accept(socket.accept().unwrap().0).unwrap();
        let mut io = accept();
        for kind in [Kind::Processed, Kind::Stale] {
            let mut f = Frame::read(&mut io).unwrap();
            assert_eq!(f.epoch, 1);
            f.kind = kind;
            f.payload.clear();
            f.write(&mut io).unwrap();
        }
        drop(io);
        let mut io = accept();
        assert_eq!(Frame::read(&mut io).unwrap().epoch, 2);
    });
    let mut p = Proxy::new(
        3,
        2,
        Identity {
            ca,
            leaf: c,
            key: ck,
        },
    );
    assert!(p.install(1, 1, routes.clone()));
    assert_eq!(p.send(1, 1, vec![1]), Ok(Kind::Processed));
    assert_eq!(p.send(1, 2, vec![1]), Ok(Kind::Stale));
    assert!(!p.install(1, 1, routes.clone()));
    assert_eq!(p.send(1, 2, vec![1]), Err(Failure::Unavailable));
    assert!(p.install(2, 2, routes));
    assert_eq!(p.send(1, 2, vec![1]), Err(Failure::Uncertain));
    task.join().unwrap();
}

#[test]
fn one_tls_accept_for_distinct_actors_and_reject_cross_actor_receipt() {
    use atto_transport::proxy::ActorPool;
    use wire_v2::v2::{Offer, Request};
    let (ca, s, sk, c, ck) = credentials();
    let tls = Listener::new(ca.clone(), s, sk, c.clone()).unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let task = std::thread::spawn(move || {
        let mut io = tls.accept(socket.accept().unwrap().0).unwrap();
        let hello = Offer::read(&mut io).unwrap();
        assert_eq!(hello.schema, 3);
        hello.write(&mut io).unwrap();
        for actor in [4, 5, 6] {
            let mut frame = Request::read(3, &mut io).unwrap().frame;
            assert_eq!((frame.actor, frame.correlation), (actor, 1));
            frame.kind = wire_v2::Kind::Processed;
            frame.payload.clear();
            if actor == 6 { frame.actor = 5; }
            frame.write(&mut io).unwrap();
        }
    });
    let mut pool = ActorPool::new(vec![5,4,6], 2, 3, Identity { ca, leaf: c, key: ck }).unwrap();
    assert!(pool.install(1, 1, vec![(addr, "localhost".into())]));
    assert_eq!(pool.send(7, 1, 10, 1234), Err(Failure::Invalid));
    for id in [4,5] {
        assert_eq!(pool.send(id, 1, 10, 1234), Ok(Kind::Processed));
    }
    assert_eq!(pool.send(6, 1, 10, 1234), Err(Failure::Uncertain));
    task.join().unwrap();
}

#[test]
fn shard_revalidation_requires_exact_rediscovery() {
    use atto_transport::proxy::ActorPool;
    use wire_v2::v2::{Offer, Request};
    let (ca, s, sk, c, ck) = credentials();
    let tls = Listener::new(ca.clone(), s, sk, c.clone()).unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        for result in [wire_v2::Kind::Stale, wire_v2::Kind::Processed] {
            let mut io = tls.accept(socket.accept().unwrap().0).unwrap();
            let hello = Offer::read(&mut io).unwrap();
            hello.write(&mut io).unwrap();
            let mut f = Request::read(3, &mut io).unwrap().frame;
            f.payload.clear();
            f.kind = result;
            f.write(&mut io).unwrap();
        }
    });
    let mut p = ActorPool::new(vec![6], 2, 3, Identity { ca, leaf: c, key: ck }).unwrap();
    let route = vec![(addr, "localhost".to_string())];
    assert!(p.install(5, 3, route.clone()));
    assert!(!p.revalidate(5, 3, &route));
    assert_eq!(p.send(6, 1, 7, 999), Ok(Kind::Stale));
    assert!(!p.revalidate(4, 3, &route));
    assert!(!p.revalidate(5, 2, &route));
    assert!(!p.revalidate(5, 3, &[(addr, "other.test".into())]));
    assert_eq!(p.send(6, 1, 7, 999), Err(Failure::Unavailable));
    assert!(p.revalidate(5, 3, &route));
    assert_eq!(p.send(6, 1, 7, 999), Ok(Kind::Processed));
    server.join().unwrap();
}
