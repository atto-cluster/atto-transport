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

use atto_transport::{connect, Listener};
#[test]
fn disjoint_pins() {
    let (ca, s, sk, c, ck) = credentials();
    for pins in [
        vec![],
        vec![(0, c.clone())],
        vec![(1, c.clone()), (2, c.clone())],
        vec![(2, c.clone()), (2, s.clone())],
    ] {
        assert!(Listener::with_peers(ca.clone(), s.clone(), sk.clone(), pins).is_err());
    }
    let listener =
        Listener::with_peers(ca.clone(), s.clone(), sk, vec![(10, s), (42, c.clone())]).unwrap();
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let server =
        std::thread::spawn(move || listener.identify(socket.accept().unwrap().0).unwrap().0);
    let _stream = connect(addr, "localhost".into(), ca, c, ck).unwrap();
    assert_eq!(server.join().unwrap(), 42);
}
