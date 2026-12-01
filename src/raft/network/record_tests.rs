//! Ordinary-record integrity across a relay that does not possess the key.
use super::request::{Operation, decode_payload, encode};
use super::wire::{connect_with_preflight, read_framed_bounded, write_framed};
use crate::auth::{Listener, Peer};
use crate::raft::probe::{ClusterStatusRequest, ClusterStatusResponse};
use crate::raft::types::test_replica;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn transfer(from: &mut TcpStream, to: &mut TcpStream, size: usize) {
    let mut bytes = vec![0; size];
    from.read_exact(&mut bytes).await.unwrap();
    to.write_all(&bytes).await.unwrap();
}

async fn status_through_relay(tamper: bool) -> anyhow::Result<usize> {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_address = backend.local_addr().unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = proxy.local_addr().unwrap();
    let mut config = (*super::tests::test_network(65_536, &[1, 2]).config).clone();
    config.peers[1].raft_address = proxy_address.to_string();
    let fingerprint = config.cluster_config_fingerprint().unwrap();
    let secret = config.cluster_secret.clone();
    let server = async move {
        let (stream, _) = backend.accept().await.unwrap();
        let mut stream = crate::auth::accept(
            stream,
            Peer::for_replica(test_replica(2), None, true),
            secret.as_deref(),
            Listener::Raft,
        )
        .await
        .unwrap();
        let request = read_framed_bounded(&mut stream, 65_536).await.unwrap();
        let _: ClusterStatusRequest = decode_payload(&request, Operation::Status).unwrap();
        let body = encode(
            Operation::Status,
            &ClusterStatusResponse {
                supports_pre_vote: true,
                config_fingerprint: Some(fingerprint),
                supports_config_identity_v1: true,
                member_count: 0,
                ..Default::default()
            },
        )
        .unwrap();
        write_framed(&mut stream, &body).await.unwrap();
    };
    let relay = async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        let mut server = TcpStream::connect(backend_address).await.unwrap();
        let mut hello = [0; 110];
        client.read_exact(&mut hello).await.unwrap();
        let overhead = if hello[8] == 4 { 40 } else { 0 };
        server.write_all(&hello).await.unwrap();
        transfer(&mut server, &mut client, 142).await;
        transfer(&mut client, &mut server, 32).await;
        transfer(&mut server, &mut client, 32).await;
        let length = client.read_u32().await.unwrap();
        server.write_u32(length).await.unwrap();
        transfer(&mut client, &mut server, length as usize + overhead).await;
        let length = server.read_u32().await.unwrap();
        let mut bytes = vec![0; length as usize + overhead];
        server.read_exact(&mut bytes).await.unwrap();
        if tamper {
            let marker = b"\"member_count\":0";
            let offset = bytes
                .windows(marker.len())
                .position(|part| part == marker)
                .unwrap();
            bytes[offset + marker.len() - 1] = b'9';
        }
        client.write_u32(length).await.unwrap();
        client.write_all(&bytes).await.unwrap();
    };
    let client = async {
        connect_with_preflight(
            &proxy_address.to_string(),
            &config,
            None,
            true,
            fingerprint,
            true,
            test_replica(1),
        )
        .await
        .map(|(_, status, _)| status.member_count)
    };
    let ((), (), result) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        tokio::join!(server, relay, client)
    })
    .await
    .unwrap();
    result
}

#[tokio::test]
async fn authenticated_preflight_accepts_unmodified_status_record() {
    assert_eq!(status_through_relay(false).await.unwrap(), 0);
}

#[tokio::test]
async fn authenticated_preflight_rejects_relay_modified_status_record() {
    let result = status_through_relay(true).await;
    assert!(
        result.is_err(),
        "accepted a modified status record: {result:?}"
    );
    assert!(format!("{:#}", result.unwrap_err()).contains("record authentication mismatch"));
}
