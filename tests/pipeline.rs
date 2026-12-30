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
    let (s, sk) = leaf("voter-1.test");
    let (c, ck) = leaf("client.local");
    (ca.der().to_vec(), s, sk, c, ck)
}

use atto_transport::{pipeline::{Pipeline,Kind}, proxy::{Failure,Identity}, Listener};
use wire_v2::v2::{Offer, Request};
use std::{net::TcpListener,io::Read};

#[test]
fn pipelined_reverse_receipts_and_duplicate_poisoning() {
    let (ca,s,sk,c,ck) = credentials();
    let tls = Listener::new(ca.clone(),s,sk,c.clone()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let task = std::thread::spawn(move || {
        let mut io = tls.accept(listener.accept().unwrap().0).unwrap();
        let hello = Offer::read(&mut io).unwrap();
        hello.write(&mut io).unwrap();
        for duplicate in [false,true] {
            let mut count = [0];
            io.read_exact(&mut count).unwrap();
            assert_eq!(count,[2]);
            let mut a = Request::read(4,&mut io).unwrap().frame;
            let mut b = Request::read(4,&mut io).unwrap().frame;
            b.kind = Kind::Full;
            b.payload.clear();
            b.write(&mut io).unwrap();
            if duplicate { a = b; }
            a.kind = Kind::Processed;
            a.payload.clear();
            a.write(&mut io).unwrap();
        }
    });
    let mut p = Pipeline::open(addr,Identity{ca,leaf:c,key:ck},1,5).unwrap();
    assert_eq!(p.send(&[(4,1,1),(4,2,2)],100),Err(Failure::Invalid));
    let items = [(4,1,10),(6,1,11)];
    assert_eq!(p.send(&items,100),Ok(vec![Kind::Processed,Kind::Full]));
    assert_eq!(p.send(&items,100),Err(Failure::Uncertain));
    assert_eq!(p.send(&items,100),Err(Failure::Unavailable));
    task.join().unwrap();
}
