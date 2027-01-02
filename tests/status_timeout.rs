use atto_transport::connect_with_timeout;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use std::{io::Read, net::TcpListener, sync::mpsc, thread, time::{Duration,Instant}};

#[test]
fn silent_tls_peer_cannot_consume_the_default_five_seconds() {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&key).unwrap();
    let client_key = KeyPair::generate().unwrap();
    let client = CertificateParams::new(vec!["client.test".into()]).unwrap()
        .signed_by(&client_key,&ca,&key).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (finish, wait) = mpsc::channel();
    let peer = thread::spawn(move || {
        let (mut tcp,_) = listener.accept().unwrap();
        let mut hello = [0;1];
        tcp.read_exact(&mut hello).unwrap();
        assert_eq!(hello,[22]);
        let _ = wait.recv_timeout(Duration::from_secs(6));
    });
    let start = Instant::now();
    let error = connect_with_timeout(addr,"voter-1.test".into(),ca.der().to_vec(),
        client.der().to_vec(),client_key.serialize_der(),Duration::from_millis(125))
        .err().expect("silent peer must time out");
    let elapsed = start.elapsed();
    finish.send(()).unwrap();
    peer.join().unwrap();
    let io = error.downcast_ref::<std::io::Error>().unwrap();
    assert!(matches!(io.kind(),std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock));
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
    for invalid in [Duration::ZERO,Duration::from_secs(6)] {
        let err = connect_with_timeout(addr,"voter-1.test".into(),vec![],vec![],vec![],invalid)
            .err().unwrap();
        assert_eq!(err.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::InvalidInput);
    }
}
