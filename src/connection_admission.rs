use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::canonical_socket_addr;

/// Two-stage connection admission: one bound before authentication and another for work accepted
/// after authentication. Dropping either permit returns its capacity immediately.
#[derive(Clone)]
pub(crate) struct ConnectionAdmission {
    unauthenticated: Arc<Semaphore>,
    authenticated: Arc<Semaphore>,
}

impl ConnectionAdmission {
    pub(crate) fn new(unauthenticated_limit: usize, authenticated_limit: usize) -> Self {
        Self {
            unauthenticated: Arc::new(Semaphore::new(unauthenticated_limit)),
            authenticated: Arc::new(Semaphore::new(authenticated_limit)),
        }
    }

    pub(crate) fn try_begin(&self) -> Option<UnauthenticatedConnection> {
        self.unauthenticated
            .clone()
            .try_acquire_owned()
            .ok()
            .map(|permit| UnauthenticatedConnection {
                _permit: permit,
                authenticated: self.authenticated.clone(),
            })
    }
}

pub(crate) struct UnauthenticatedConnection {
    _permit: OwnedSemaphorePermit,
    authenticated: Arc<Semaphore>,
}

impl UnauthenticatedConnection {
    pub(crate) fn try_authenticate(self) -> Result<AuthenticatedConnection, Self> {
        match self.authenticated.clone().try_acquire_owned() {
            Ok(permit) => Ok(AuthenticatedConnection { _permit: permit }),
            Err(_) => Err(self),
        }
    }
}

pub(crate) struct AuthenticatedConnection {
    _permit: OwnedSemaphorePermit,
}

/// Shared cap on bytes reserved for authenticated inbound frame bodies. A permit is acquired from
/// the declared length before allocating and remains owned by the frame until dispatch drops it.
#[derive(Clone)]
pub(crate) struct FrameByteBudget {
    bytes: Arc<Semaphore>,
}

impl FrameByteBudget {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            bytes: Arc::new(Semaphore::new(limit)),
        }
    }

    pub(crate) fn try_reserve(&self, bytes: u32) -> std::io::Result<FrameBytePermit> {
        if bytes == 0 {
            return Ok(FrameBytePermit { _permit: None });
        }
        self.bytes
            .clone()
            .try_acquire_many_owned(bytes)
            .map(|permit| FrameBytePermit {
                _permit: Some(permit),
            })
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::OutOfMemory,
                    format!("in-flight frame byte budget exhausted by {bytes}-byte frame"),
                )
            })
    }

    #[cfg(test)]
    pub(crate) fn available_bytes(&self) -> usize {
        self.bytes.available_permits()
    }
}

#[derive(Debug)]
pub(crate) struct FrameBytePermit {
    _permit: Option<OwnedSemaphorePermit>,
}

#[derive(Debug)]
pub(crate) struct ConnectFailed;

impl std::fmt::Display for ConnectFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("outbound TCP connection failed")
    }
}

impl std::error::Error for ConnectFailed {}

/// Connect from the IP advertised for this node instead of relying on the host's route-selected
/// source. Inbound identity checks can then reject spoofed peer IDs without breaking multihomed
/// nodes whose default egress address differs from their cluster address.
pub(crate) async fn connect_from_advertised(
    local_address: &str,
    remote_address: &str,
) -> anyhow::Result<tokio::net::TcpStream> {
    let mut local = canonical_socket_addr(local_address.parse()?);
    local.set_port(0);
    let remote = canonical_socket_addr(remote_address.parse()?);
    anyhow::ensure!(
        local.is_ipv4() == remote.is_ipv4(),
        "local advertised address {local_address} and remote address {remote_address} use different families"
    );
    let socket = if remote.is_ipv4() {
        tokio::net::TcpSocket::new_v4()?
    } else {
        tokio::net::TcpSocket::new_v6()?
    };
    #[cfg(test)]
    if test_support::resets_on_close(local.ip()) {
        socket.set_zero_linger()?;
    }
    socket.bind(local)?;
    // A blackhole route can surface as InvalidInput before any protocol exchange.
    socket
        .connect(remote)
        .await
        .map_err(|error| anyhow::Error::new(error).context(ConnectFailed))
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::BTreeSet;
    use std::net::IpAddr;
    use std::sync::{Mutex, OnceLock};

    fn reset_sources() -> &'static Mutex<BTreeSet<IpAddr>> {
        static SOURCES: OnceLock<Mutex<BTreeSet<IpAddr>>> = OnceLock::new();
        SOURCES.get_or_init(Mutex::default)
    }

    pub(crate) fn reset_source_on_close(source: IpAddr) {
        reset_sources().lock().unwrap().insert(source);
    }

    pub(super) fn resets_on_close(source: IpAddr) -> bool {
        reset_sources().lock().unwrap().contains(&source)
    }
}

#[cfg(test)]
mod tests {
    use super::{ConnectionAdmission, connect_from_advertised};

    #[tokio::test]
    async fn only_tcp_connect_errors_carry_the_transport_marker() {
        let reserved = tokio::net::TcpSocket::new_v4().unwrap();
        reserved.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let error =
            connect_from_advertised("127.0.0.1:0", &reserved.local_addr().unwrap().to_string())
                .await
                .unwrap_err();
        assert!(error.downcast_ref::<super::ConnectFailed>().is_some());
        assert!(error.downcast_ref::<std::io::Error>().is_some());
        assert!(error.to_string().contains("TCP connection failed"));

        for remote in ["invalid-address", "[::1]:17100"] {
            let error = connect_from_advertised("127.0.0.1:0", remote)
                .await
                .unwrap_err();
            assert!(error.downcast_ref::<super::ConnectFailed>().is_none());
            assert_eq!(
                crate::consensus_freshness::failure_kind(&error),
                crate::consensus_freshness::FailureKind::Rejected
            );
        }
    }

    #[test]
    fn saturation_is_shed_and_capacity_recovers_after_permits_drop() {
        let admission = ConnectionAdmission::new(1, 1);

        let Some(first) = admission.try_begin() else {
            panic!("first unauthenticated connection should be admitted");
        };
        assert!(
            admission.try_begin().is_none(),
            "unauthenticated capacity must be bounded"
        );

        let Ok(authenticated) = first.try_authenticate() else {
            panic!("first authenticated connection should be admitted");
        };
        let Some(second) = admission.try_begin() else {
            panic!("authentication must release unauthenticated capacity");
        };
        let Err(rejected) = second.try_authenticate() else {
            panic!("authenticated capacity must be bounded independently");
        };
        drop(rejected);
        drop(authenticated);

        let Some(recovered) = admission.try_begin() else {
            panic!("unauthenticated capacity should recover after rejection");
        };
        assert!(
            recovered.try_authenticate().is_ok(),
            "authenticated capacity should recover after its permit drops"
        );
    }

    #[tokio::test]
    async fn outbound_connection_uses_the_advertised_source_ip() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            connect_from_advertised("127.0.0.2:17110", &remote.to_string())
                .await
                .unwrap()
        });

        let (_server, observed) = listener.accept().await.unwrap();
        assert_eq!(
            observed.ip(),
            "127.0.0.2".parse::<std::net::IpAddr>().unwrap()
        );
        client.await.unwrap();
    }
}
