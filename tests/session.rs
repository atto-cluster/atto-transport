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
use std::{
    io::{Read, Write},
    net::TcpListener,
};
#[test]
fn persistent_and_pinned() {
    let (ca, s, sk, c, ck) = credentials();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let good = atto_transport::Listener::new(ca.clone(), s.clone(), sk.clone(), c.clone()).unwrap();
    let other = atto_transport::Listener::new(ca.clone(), s.clone(), sk, s).unwrap();
    let task = std::thread::spawn(move || {
        let mut stream = good.accept(listener.accept().unwrap().0).unwrap();
        for i in 1..=2 {
            let mut buf = [0];
            stream.read_exact(&mut buf).unwrap();
            assert_eq!(buf, [i]);
            stream.write_all(&buf).unwrap();
        }
        assert!(other.accept(listener.accept().unwrap().0).is_err());
    });
    let dial = || {
        atto_transport::connect(addr, "localhost".into(), ca.clone(), c.clone(), ck.clone())
            .unwrap()
    };
    let mut stream = dial();
    for i in 1..=2 {
        stream.write_all(&[i]).unwrap();
        let mut buf = [0];
        stream.read_exact(&mut buf).unwrap();
        assert_eq!(buf, [i]);
    }
    let _denied = dial();
    task.join().unwrap();
}
