use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName},
    server::WebPkiClientVerifier,
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
};
use std::{
    io,
    net::{SocketAddr, TcpStream},
    sync::Arc,
    time::Duration,
};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TIMEOUT: Duration = Duration::from_secs(5);
fn prepare(s: &TcpStream) -> Result<()> {
    s.set_nodelay(true)?;
    s.set_read_timeout(Some(TIMEOUT))?;
    s.set_write_timeout(Some(TIMEOUT))?;
    Ok(())
}
fn trust(ca: Vec<u8>) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(ca))?;
    Ok(roots)
}
pub struct Listener(Arc<ServerConfig>, Vec<(u64, Vec<u8>)>);
impl Listener {
    pub fn new(ca: Vec<u8>, cert: Vec<u8>, key: Vec<u8>, allowed: Vec<u8>) -> Result<Self> {
        Self::with_peers(ca, cert, key, vec![(1, allowed)])
    }
    /// Map distinct TLS leaves to fixed peer IDs. Do not trust an ID in application bytes.
    pub fn with_peers(
        ca: Vec<u8>,
        cert: Vec<u8>,
        key: Vec<u8>,
        allowed: Vec<(u64, Vec<u8>)>,
    ) -> Result<Self> {
        if !(1..=256).contains(&allowed.len())
            || allowed.iter().enumerate().any(|(i, (id, leaf))| {
                *id == 0
                    || leaf.is_empty()
                    || allowed[..i]
                        .iter()
                        .any(|(prev, pin)| prev == id || pin == leaf)
            })
        {
            return Err("ambiguous or empty peer configuration".into());
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(trust(ca)?),
            Arc::new(rustls::crypto::ring::default_provider()),
        )
        .build()?;
        let cfg =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .with_client_cert_verifier(verifier)
                .with_single_cert(vec![cert.into()], PrivatePkcs8KeyDer::from(key).into())?;
        Ok(Self(Arc::new(cfg), allowed))
    }
    pub fn accept(&self, s: TcpStream) -> Result<StreamOwned<ServerConnection, TcpStream>> {
        self.identify(s).map(|(_, s)| s)
    }
    pub fn identify(
        &self,
        mut s: TcpStream,
    ) -> Result<(u64, StreamOwned<ServerConnection, TcpStream>)> {
        prepare(&s)?;
        let mut conn = ServerConnection::new(self.0.clone())?;
        while conn.is_handshaking() {
            conn.complete_io(&mut s)?;
        }
        let peer = conn
            .peer_certificates()
            .and_then(|chain| chain.first())
            .and_then(|leaf| {
                self.1
                    .iter()
                    .find(|(_, pin)| pin.as_slice() == leaf.as_ref())
            })
            .map(|(id, _)| *id)
            .ok_or_else(|| io::Error::from(io::ErrorKind::PermissionDenied))?;
        Ok((peer, StreamOwned::new(conn, s)))
    }
}
pub fn connect(
    addr: SocketAddr,
    name: String,
    ca: Vec<u8>,
    cert: Vec<u8>,
    key: Vec<u8>,
) -> Result<StreamOwned<ClientConnection, TcpStream>> {
    connect_with_timeout(addr, name, ca, cert, key, TIMEOUT)
}

/// Choose a shorter per-operation timeout for transient status probes.
/// Caps TCP connect and blocking socket I/O separately. Callers must check
/// their overall deadline again before acting on a successful observation.
pub fn connect_with_timeout(
    addr: SocketAddr,
    name: String,
    ca: Vec<u8>,
    cert: Vec<u8>,
    key: Vec<u8>,
    timeout: Duration,
) -> Result<StreamOwned<ClientConnection, TcpStream>> {
    if timeout.is_zero() || timeout > TIMEOUT {
        return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
    }
    let cfg =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(trust(ca)?)
            .with_client_auth_cert(vec![cert.into()], PrivatePkcs8KeyDer::from(key).into())?;
    let mut conn = ClientConnection::new(Arc::new(cfg), ServerName::try_from(name)?)?;
    let mut s = TcpStream::connect_timeout(&addr, timeout)?;
    s.set_nodelay(true)?;
    s.set_read_timeout(Some(timeout))?;
    s.set_write_timeout(Some(timeout))?;
    while conn.is_handshaking() {
        conn.complete_io(&mut s)?;
    }
    Ok(StreamOwned::new(conn, s))
}

pub mod proxy;

pub mod pipeline;
