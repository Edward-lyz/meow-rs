//! Native Tsubasa v2 stream adapter. One authenticated transport per node,
//! including simultaneous probes and user dials. No TUN or helper process.
use async_trait::async_trait;
use bytes::Bytes;
use meow_common::{
    socket_protect::{
        bind_udp_for_peer, canonical_socket_addr, enlarge_udp_recv_buffer, resolve_host_all,
    },
    AdapterType, MeowError, Metadata, ProxyAdapter, ProxyConn, ProxyHealth, ProxyPacketConn,
    Result,
};
use parking_lot::Mutex;
pub use shoes_tsubasa::{Carrier, Settings as TsubasaOptions};
use shoes_tsubasa::{Client, Config, Stream};
use std::{
    collections::HashMap,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{mpsc, watch, Mutex as AsyncMutex, OnceCell},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

pub struct TsubasaAdapter {
    name: String,
    server: String,
    port: u16,
    addr: String,
    options: TsubasaOptions,
    config: OnceCell<Config>,
    health: ProxyHealth,
    current: Mutex<Arc<Session>>,
}

#[derive(Default)]
struct Session {
    // Share failure with the entire waiting cohort. get_or_try_init would
    // serialize a fresh handshake for each waiter when the peer is down.
    transport: OnceCell<io::Result<Client>>,
    // One cancellation tree and current UDP dial target per route epoch.
    // Refreshes can drain old flows. A route reset cancels the entire tree.
    active: watch::Sender<Option<Client>>,
    cancel: CancellationToken,
    replaced_at: Option<Instant>,
    fallback: Mutex<Option<Client>>,
}

impl TsubasaAdapter {
    pub fn new(name: &str, server: &str, port: u16, options: TsubasaOptions) -> io::Result<Self> {
        // OpenHarmony also reports target_os=linux but requires per-fd VPN
        // protection. Only the injected UDP factory can satisfy that policy.
        if cfg!(target_env = "ohos") && options.carrier == Carrier::FakeTcp {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Tsubasa FakeTCP cannot protect raw sockets on OpenHarmony",
            ));
        }
        options.validate()?;
        if options.external_rst_rule {
            return Err(io::Error::other("external-rst-rule is a server option"));
        }
        let server = server
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .filter(|s| s.parse::<std::net::Ipv6Addr>().is_ok())
            .unwrap_or(server);
        if port == 0 || server.is_empty() || server.chars().any(char::is_whitespace) {
            return Err(io::Error::other("invalid Tsubasa endpoint"));
        }
        let addr = match server.parse::<IpAddr>() {
            Ok(ip) => {
                if options.carrier == Carrier::FakeTcp && ip.is_ipv6() {
                    return Err(io::Error::other("FakeTCP requires an IPv4 endpoint"));
                }
                SocketAddr::new(ip, port).to_string()
            }
            Err(_) if server.contains([':', '[', ']']) => {
                return Err(io::Error::other("invalid Tsubasa endpoint"))
            }
            Err(_) => format!("{server}:{port}"),
        };
        Ok(Self {
            name: name.into(),
            addr,
            server: server.into(),
            port,
            options,
            config: OnceCell::new(),
            health: ProxyHealth::new(),
            current: Mutex::default(),
        })
    }
    async fn establish(&self, cancel: &CancellationToken) -> io::Result<Client> {
        let mut cfg = self
            .config
            .get_or_try_init(|| self.options.prepare())
            .await?
            .clone();
        cfg.cancellation = cancel.clone();
        let addrs = resolve_host_all(&self.server, self.port).await?;
        let peer = addrs
            .into_iter()
            .map(canonical_socket_addr)
            .find(|p| cfg.carrier == Carrier::Udp || p.is_ipv4())
            .ok_or_else(|| io::Error::other("no suitable address for Tsubasa endpoint"))?;
        match cfg.carrier {
            Carrier::Udp => {
                shoes_tsubasa::connect_udp_with(peer, cfg, || async {
                    let socket = bind_udp_for_peer(peer.ip()).await?;
                    enlarge_udp_recv_buffer(&socket);
                    Ok(socket)
                })
                .await
            }
            Carrier::FakeTcp => shoes_tsubasa::connect(peer, cfg).await,
        }
    }
    async fn client(&self) -> io::Result<(Client, watch::Receiver<Option<Client>>)> {
        if self.options.carrier == Carrier::FakeTcp {
            let opts = meow_common::socket_protect::dialer_opts();
            if opts.routing_mark.is_some_and(|m| m != 0)
                || opts.interface_name.as_ref().is_some_and(|s| !s.is_empty())
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "FakeTCP cannot honor an outbound interface or routing mark",
                ));
            }
        }
        let session = {
            let mut guard = self.current.lock();
            if let Some(result) = guard.transport.get() {
                match result {
                    Ok(client) if !client.is_closed() => {
                        // Do not repeatedly pay for handshakes during one
                        // bad interval. Existing streams own their client.
                        if client.is_degraded()
                            && guard
                                .replaced_at
                                .is_none_or(|at| at.elapsed() >= Duration::from_secs(20))
                        {
                            tracing::debug!("Tsubasa refreshing a persistently lossy session");
                            *guard = Arc::new(Session {
                                cancel: guard.cancel.clone(),
                                active: guard.active.clone(),
                                replaced_at: Some(Instant::now()),
                                fallback: Mutex::new(Some(client.clone())),
                                ..Session::default()
                            });
                        }
                    }
                    _ => {
                        *guard = Arc::new(Session {
                            cancel: guard.cancel.clone(),
                            active: guard.active.clone(),
                            ..Session::default()
                        });
                    }
                }
            }
            guard.clone()
        };
        let client = tokio::select! {
            biased;
            _ = session.cancel.cancelled() => return Err(io::ErrorKind::ConnectionAborted.into()),
            result = session.transport.get_or_init(|| async {
                let new=self.establish(&session.cancel).await;
                let previous=session.fallback.lock().take();
                let selected=match (new,previous){
                    (Err(_),Some(old)) if !old.is_closed()=>Ok(old),
                    (result,_)=>result,
                };
                if let Ok(c)=&selected {
                    session.active.send_replace(Some(c.clone()));
                }
                selected
            }) => result,
        }
        .as_ref()
        .map_err(meow_common::rebuild_io_error_preserving_type)?;
        // A reset can land between the cancellation poll and publication.
        if session.cancel.is_cancelled() {
            client.shutdown();
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        Ok((client.clone(), session.active.subscribe()))
    }
}

#[async_trait]
impl ProxyAdapter for TsubasaAdapter {
    fn name(&self) -> &str {
        &self.name
    }
    fn adapter_type(&self) -> AdapterType {
        AdapterType::Tsubasa
    }
    fn addr(&self) -> &str {
        &self.addr
    }
    fn support_udp(&self) -> bool {
        self.options.udp
    }
    fn health(&self) -> &ProxyHealth {
        &self.health
    }
    fn reset_sessions(&self) {
        let previous = std::mem::take(&mut *self.current.lock());
        previous.cancel.cancel();
        if let Some(fallback) = previous.fallback.lock().take() {
            fallback.shutdown();
        }
        if let Some(Ok(client)) = previous.transport.get() {
            client.shutdown();
        }
    }
    async fn dial_tcp(&self, meta: &Metadata) -> Result<Box<dyn ProxyConn>> {
        if meta.host.is_empty() && meta.dst_ip.is_none() {
            return Err(MeowError::Proxy("Tsubasa requires a destination".into()));
        }
        let target = destination(meta, false)?;
        let (client, _) = self.client().await?;
        let stream = client.open(target.clone(), false).await?;
        Ok(Box::new(TcpFlow { stream, target }))
    }
    async fn dial_udp(&self, meta: &Metadata) -> Result<Box<dyn ProxyPacketConn>> {
        if !self.support_udp() {
            return Err(MeowError::NotSupported("Tsubasa UDP disabled".into()));
        }
        let target = meta
            .domain_udp_target()
            .map(|_| destination(meta, true))
            .transpose()?;
        let (_, active) = self.client().await?;
        Ok(Box::new(Association::new(active, target)))
    }
}

fn destination(meta: &Metadata, udp: bool) -> Result<String> {
    let target = if let Ok(ip) = meta.host.parse::<IpAddr>() {
        SocketAddr::new(ip, meta.dst_port).to_string()
    } else {
        meta.remote_address().to_string()
    };
    // Reject malformed OPENs before DNS, key preparation or a handshake.
    // OPEN has a one-byte length, including the UDP service prefix.
    let prefix = if udp { "udp:" } else { "" };
    if meta.dst_port == 0
        || target.len() + prefix.len() > u8::MAX as usize
        || target.chars().any(char::is_control)
        || (!udp && target.starts_with("udp:"))
    {
        return Err(MeowError::NotSupported(
            "invalid Tsubasa destination".into(),
        ));
    }
    Ok(target)
}

struct TcpFlow {
    stream: Stream,
    target: String,
}
impl ProxyConn for TcpFlow {
    fn remote_destination(&self) -> String {
        self.target.clone()
    }
}
impl AsyncRead for TcpFlow {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}
impl AsyncWrite for TcpFlow {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

struct DatagramFlow {
    stream: Arc<Stream>,
    last_send: Instant,
    reader: AbortOnDropHandle<()>,
}

// Match the transport idle interval and bound fan-out on small routers.
const FLOW_IDLE: Duration = Duration::from_secs(120);
const MAX_FLOWS: usize = 32;

struct Association {
    active: watch::Receiver<Option<Client>>,
    target: Option<String>,
    flows: Arc<AsyncMutex<HashMap<SocketAddr, DatagramFlow>>>,
    responses: mpsc::Sender<(Bytes, SocketAddr)>,
    rx: AsyncMutex<mpsc::Receiver<(Bytes, SocketAddr)>>,
    closed: CancellationToken,
}

impl Association {
    fn new(active: watch::Receiver<Option<Client>>, target: Option<String>) -> Self {
        // Bounded return path shared by all destinations; never block the reader.
        let (responses, rx) = mpsc::channel(64);
        Self {
            active,
            target,
            responses,
            rx: AsyncMutex::new(rx),
            flows: Arc::default(),
            closed: CancellationToken::new(),
        }
    }
    async fn disconnected(&self) {
        let mut updates = self.active.clone();
        loop {
            let Some(client) = updates.borrow_and_update().clone() else {
                return;
            };
            tokio::select! {
                biased;
                _=self.closed.cancelled()=>return,
                changed=updates.changed()=>{if changed.is_err(){return}},
                _=client.closed()=>return,
            }
        }
    }
    async fn send(&self, buf: &[u8], addr: SocketAddr) -> io::Result<usize> {
        let limit = self
            .active
            .borrow()
            .as_ref()
            .filter(|c| !c.is_closed())
            .ok_or(io::ErrorKind::NotConnected)?
            .max_datagram_size();
        if buf.len() > limit {
            return Err(meow_common::per_packet_payload_budget_error("tsubasa"));
        }
        if self.target.is_none() && addr.port() == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut flows = self.flows.lock().await;
        let count = flows.len();
        let flow = match flows.entry(addr) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if count >= MAX_FLOWS {
                    return Err(meow_common::local_resource_limit(
                        "Tsubasa UDP association full",
                    ));
                }
                let target = self.target.clone().unwrap_or_else(|| addr.to_string());
                let client = self
                    .active
                    .borrow()
                    .clone()
                    .ok_or(io::ErrorKind::NotConnected)?;
                let stream = Arc::new(client.open(target, true).await?);
                let input = Arc::clone(&stream);
                let responses = self.responses.clone();
                let cancel = self.closed.clone();
                // Only the association owns the map. Dropping it aborts all readers.
                let owner = Arc::downgrade(&self.flows);
                let reader = AbortOnDropHandle::new(tokio::spawn(async move {
                    let mut deadline = Instant::now() + FLOW_IDLE;
                    loop {
                        let result = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            value = tokio::time::timeout_at(deadline, input.recv_datagram()) => value,
                        };
                        match result {
                            Ok(Ok(data)) => {
                                deadline = Instant::now() + FLOW_IDLE;
                                if let Err(mpsc::error::TrySendError::Closed(_)) =
                                    responses.try_send((data, addr))
                                {
                                    break;
                                }
                            }
                            Ok(Err(_)) => break,
                            Err(_) => {
                                let Some(owner) = owner.upgrade() else { return };
                                let mut flows = owner.lock().await;
                                let Some(flow) = flows.get(&addr) else { return };
                                deadline = flow.last_send + FLOW_IDLE;
                                if deadline <= Instant::now() {
                                    flows.remove(&addr);
                                    return;
                                }
                            }
                        }
                    }
                    if let Some(owner) = owner.upgrade() {
                        owner.lock().await.remove(&addr);
                    }
                }));
                entry.insert(DatagramFlow {
                    stream,
                    last_send: Instant::now(),
                    reader,
                })
            }
        };
        flow.stream.send_datagram(buf).await?;
        flow.last_send = Instant::now();
        Ok(buf.len())
    }
}

#[async_trait]
impl ProxyPacketConn for Association {
    fn udp_target_is_delegated(&self) -> bool {
        self.target.is_some()
    }
    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(([0, 0, 0, 0], 0).into())
    }
    fn close(&self) -> Result<()> {
        self.closed.cancel();
        Ok(())
    }
    fn controller_closed(&self) -> Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(self.disconnected())
    }
    async fn writes_quiesced(&self) {
        if self.closed.is_cancelled() {
            let flows = std::mem::take(&mut *self.flows.lock().await);
            for flow in flows.into_values() {
                let _ = flow.reader.await;
            }
        }
    }
    async fn read_packet(&self, buf: &mut [u8]) -> Result<(usize, SocketAddr)> {
        tokio::select! {
            biased;
            _ = self.closed.cancelled() => Err(io::Error::from(io::ErrorKind::BrokenPipe).into()),
            _ = self.disconnected() => Err(io::Error::from(io::ErrorKind::ConnectionReset).into()),
            packet = async { self.rx.lock().await.recv().await } => {
                let (data, addr) = packet.ok_or_else(|| io::Error::from(io::ErrorKind::BrokenPipe))?;
                if data.len() > buf.len() {
                    return Err(io::Error::other("Tsubasa UDP receive buffer too small").into())
                }
                buf[..data.len()].copy_from_slice(&data);
                Ok((data.len(), addr))
            }
        }
    }
    async fn write_packet(&self, buf: &[u8], addr: &SocketAddr) -> Result<usize> {
        tokio::select! {
            biased;
            _ = self.closed.cancelled() => Err(io::Error::from(io::ErrorKind::BrokenPipe).into()),
            result = self.send(buf, *addr) => Ok(result?),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meow_common::Network;
    use tokio::time::timeout;

    fn options() -> TsubasaOptions {
        let mut settings = TsubasaOptions::default();
        settings.psk.push_str(&"ab".repeat(32));
        settings
    }

    #[tokio::test]
    async fn invalid_targets_do_not_start_a_handshake() {
        let adapter = TsubasaAdapter::new("node", "[::1]", 443, options()).unwrap();
        assert_eq!(adapter.addr(), "[::1]:443");
        let mut meta = Metadata {
            host: "x".repeat(255).into(),
            dst_port: 53,
            ..Default::default()
        };
        assert!(adapter.dial_tcp(&meta).await.is_err());
        meta.network = Network::Udp;
        assert!(adapter.dial_udp(&meta).await.is_err());
        meta.host = "::1".into();
        meta.dst_port = 0;
        assert!(adapter.dial_udp(&meta).await.is_err());
        assert!(adapter.config.get().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn handshake_failure_is_shared_and_next_dial_can_retry() {
        let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let adapter = TsubasaAdapter::new(
            "node",
            "127.0.0.1",
            sink.local_addr().unwrap().port(),
            options(),
        )
        .unwrap();
        let previous = Arc::clone(&adapter.current.lock());
        let (a, b) = tokio::join!(adapter.client(), adapter.client());
        assert_eq!(a.err().unwrap().kind(), io::ErrorKind::TimedOut);
        assert_eq!(b.err().unwrap().kind(), io::ErrorKind::TimedOut);
        let failed = previous.transport.get().unwrap();
        assert!(failed.is_err());
        assert!(Arc::ptr_eq(&previous, &adapter.current.lock()));
        assert!(adapter.client().await.is_err());
        assert!(!Arc::ptr_eq(&previous, &adapter.current.lock()));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn faketcp_rejects_effective_route_constraints_before_dial() {
        let mut settings = options();
        settings.carrier = Carrier::FakeTcp;
        let adapter = TsubasaAdapter::new("node", "127.0.0.1", 443, settings);
        if cfg!(target_env = "ohos") {
            assert_eq!(adapter.err().unwrap().kind(), io::ErrorKind::Unsupported);
            return;
        }
        let adapter = adapter.unwrap();
        // Both constraints must fail before binding the direct-only carrier.
        for opts in [
            meow_common::DialerOpts {
                routing_mark: Some(123),
                ..Default::default()
            },
            meow_common::DialerOpts {
                interface_name: Some("test-interface".into()),
                ..Default::default()
            },
        ] {
            let result = meow_common::dialer_opts_scope(opts, adapter.client()).await;
            assert_eq!(result.err().unwrap().kind(), io::ErrorKind::Unsupported);
            assert!(adapter.config.get().is_none());
        }
    }

    #[tokio::test]
    async fn refreshed_udp_destinations_switch_and_route_reset_cancels_both_generations() {
        timeout(Duration::from_secs(8), async {
            let config = options();
            let mut listener = shoes_tsubasa::listen(
                "127.0.0.1:0".parse().unwrap(),
                config.prepare().await.unwrap(),
            )
            .await
            .unwrap();
            let adapter =
                TsubasaAdapter::new("node", "127.0.0.1", listener.local_addr().port(), config)
                    .unwrap();
            let (first, active) = adapter.client().await.unwrap();
            let association = Association::new(active, None);
            let old_dest = "127.0.0.1:53".parse().unwrap();
            association.send(b"one", old_dest).await.unwrap();
            let old = listener.accept().await.unwrap();
            assert_eq!(old.stream.recv_datagram().await.unwrap().as_ref(), b"one");
            {
                let mut current = adapter.current.lock();
                *current = Arc::new(Session {
                    active: current.active.clone(),
                    cancel: current.cancel.clone(),
                    fallback: Mutex::new(Some(first.clone())),
                    ..Session::default()
                });
            }
            let (second, _) = adapter.client().await.unwrap();
            association
                .send(b"two", "127.0.0.1:54".parse().unwrap())
                .await
                .unwrap();
            let new = listener.accept().await.unwrap();
            assert_ne!(new.peer, old.peer);
            assert_eq!(new.stream.recv_datagram().await.unwrap().as_ref(), b"two");
            association.send(b"still old", old_dest).await.unwrap();
            assert_eq!(
                old.stream.recv_datagram().await.unwrap().as_ref(),
                b"still old"
            );
            adapter.reset_sessions();
            tokio::join!(
                first.closed(),
                second.closed(),
                association.controller_closed()
            );
            assert!(association
                .send(b"no", "127.0.0.1:55".parse().unwrap())
                .await
                .is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn concurrent_dials_share_transport_and_udp_preserves_reply_sources() {
        timeout(Duration::from_secs(10), async {
            let settings = options();
            let mut listener = shoes_tsubasa::listen(
                "127.0.0.1:0".parse().unwrap(),
                settings.prepare().await.unwrap(),
            )
            .await
            .unwrap();
            let adapter =
                TsubasaAdapter::new("node", "127.0.0.1", listener.local_addr().port(), settings)
                    .unwrap();
            let tcp = Metadata {
                host: "::1".into(),
                dst_port: 443,
                ..Default::default()
            };
            let udp = Metadata {
                network: Network::Udp,
                ..Default::default()
            };
            let (tcp, udp) =
                tokio::try_join!(adapter.dial_tcp(&tcp), adapter.dial_udp(&udp)).unwrap();
            assert_eq!(tcp.as_ref().remote_destination(), "[::1]:443");
            let first = listener.accept().await.unwrap();
            assert_eq!(first.target, "[::1]:443");
            let mut buf = [0; 8];
            let mut peers = Vec::new();
            for addr in ["127.0.0.1:53", "[::1]:5353"] {
                let dst = addr.parse().unwrap();
                let err = udp
                    .write_packet(&[0; shoes_tsubasa::MAX_DATAGRAM + 1], &dst)
                    .await
                    .unwrap_err();
                assert!(err.is_per_packet_payload_budget());
                udp.write_packet(b"ping", &dst).await.unwrap();
                let incoming = listener.accept().await.unwrap();
                assert_eq!(incoming.peer, first.peer);
                assert_eq!(incoming.target, addr);
                assert_eq!(incoming.stream.recv_datagram().await.unwrap(), &b"ping"[..]);
                incoming.stream.send_datagram(b"pong").await.unwrap();
                assert_eq!(udp.read_packet(&mut buf).await.unwrap(), (4, dst));
                assert_eq!(&buf[..4], b"pong");
                peers.push(incoming.stream);
            }
            udp.close().unwrap();
            udp.controller_closed().await;
            udp.writes_quiesced().await;
            assert!(udp.read_packet(&mut buf).await.is_err());
            for stream in peers {
                assert!(stream.recv_datagram().await.is_err());
            }
            let named = Metadata {
                network: Network::Udp,
                host: "::1".into(),
                dst_port: 53,
                ..Default::default()
            };
            let named = adapter.dial_udp(&named).await.unwrap();
            assert!(named.udp_target_is_delegated());
            named
                .write_packet(b"ping", &"0.0.0.0:53".parse().unwrap())
                .await
                .unwrap();
            assert_eq!(listener.accept().await.unwrap().target, "[::1]:53");
            adapter.reset_sessions();
            named.controller_closed().await;
            assert!(named.read_packet(&mut buf).await.is_err());
        })
        .await
        .expect("Tsubasa loopback stalled");
    }
}
