use super::*;

use std::io;
use tokio::io::AsyncWriteExt;

const KEY: &str = "record-test-key-0123456789abcdef0123456789";

fn channel<S>(io: S, initiator: bool) -> Connection<S> {
    Connection::new(
        io,
        AuthenticatedPeer {
            peer: Peer::new(2, None, true),
            binding: [7; 32],
        },
        Some(KEY),
        Listener::Raft,
        initiator,
    )
    .unwrap()
}

async fn encoded(body: &[u8], initiator: bool) -> Vec<u8> {
    let mut sender = channel(Vec::new(), initiator);
    sender.write(body).await.unwrap();
    sender.io
}

#[tokio::test]
async fn records_round_trip_in_both_directions_and_reserve_overhead() {
    for initiator in [true, false] {
        let bytes = encoded(b"not decoded here", initiator).await;
        let mut receiver = channel(&bytes[..], !initiator);
        let (body, permit) = receiver
            .read(64, |size| {
                assert_eq!(size, 16 + 40);
                Ok(91)
            })
            .await
            .unwrap();
        assert_eq!(body, b"not decoded here");
        assert_eq!(permit, 91);
    }
}

#[tokio::test]
async fn payload_length_sequence_and_tag_tampering_fail_and_poison() {
    let original = encoded(b"payload", true).await;
    for offset in [3, 11, 12, original.len() - 1] {
        let mut changed = original.clone();
        changed[offset] ^= 1;
        changed.extend_from_slice(&original);
        let mut receiver = channel(&changed[..], false);
        assert!(
            receiver.read(64, |_| Ok(())).await.is_err(),
            "offset {offset}"
        );
        assert!(
            receiver.read(64, |_| Ok(())).await.is_err(),
            "reused offset {offset}"
        );
    }
}

#[tokio::test]
async fn truncation_at_every_boundary_is_rejected() {
    let bytes = encoded(b"body", true).await;
    for end in 0..bytes.len() {
        let mut receiver = channel(&bytes[..end], false);
        assert!(receiver.read(64, |_| Ok(())).await.is_err(), "end {end}");
        assert!(receiver.read(64, |_| Ok(())).await.is_err());
    }
}

#[tokio::test]
async fn replay_gaps_and_reordering_are_rejected() {
    let mut sender = channel(Vec::new(), true);
    sender.write(b"first").await.unwrap();
    let first_len = 44 + 5;
    sender.write(b"second").await.unwrap();
    let bytes = sender.io;
    let mut valid = channel(&bytes[..], false);
    assert_eq!(valid.read(64, |_| Ok(())).await.unwrap().0, b"first");
    assert_eq!(valid.read(64, |_| Ok(())).await.unwrap().0, b"second");
    let repeated = [bytes[..first_len].to_vec(), bytes[..first_len].to_vec()].concat();
    let mut replay = channel(&repeated[..], false);
    replay.read(64, |_| Ok(())).await.unwrap();
    assert!(replay.read(64, |_| Ok(())).await.is_err());
    let mut gap = channel(&bytes[first_len..], false);
    assert!(gap.read(64, |_| Ok(())).await.is_err());
    let reordered = [bytes[first_len..].to_vec(), bytes[..first_len].to_vec()].concat();
    assert!(
        channel(&reordered[..], false)
            .read(64, |_| Ok(()))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn key_direction_listener_and_connection_binding_are_authenticated() {
    let bytes = encoded(b"payload", true).await;
    let mut reflected = channel(&bytes[..], true);
    assert!(reflected.read(64, |_| Ok(())).await.is_err());
    for (secret, listener, binding) in [
        (Some("other-secret"), Listener::Raft, [7; 32]),
        (Some(KEY), Listener::Submit, [7; 32]),
        (Some(KEY), Listener::Raft, [8; 32]),
    ] {
        let authenticated = AuthenticatedPeer {
            peer: Peer::new(2, None, true),
            binding,
        };
        let mut receiver =
            Connection::new(&bytes[..], authenticated, secret, listener, false).unwrap();
        assert!(receiver.read(64, |_| Ok(())).await.is_err());
    }
}

#[tokio::test]
async fn oversized_and_unreservable_lengths_fail_before_body_read() {
    let bytes = 65_u32.to_be_bytes();
    let mut receiver = channel(&bytes[..], false);
    let result = receiver
        .read(64, |_| -> io::Result<()> {
            panic!("allocated oversized frame")
        })
        .await;
    assert!(matches!(
        result,
        Err(crate::frame::ReadError::TooLarge { .. })
    ));
    let bytes = 32_u32.to_be_bytes();
    let mut receiver = channel(&bytes[..], false);
    let result = receiver
        .read(64, |size| -> io::Result<()> {
            assert_eq!(size, 72);
            Err(io::Error::from(io::ErrorKind::OutOfMemory))
        })
        .await;
    assert_eq!(
        result.unwrap_err().into_io().kind(),
        io::ErrorKind::OutOfMemory
    );
}

#[tokio::test]
async fn cancelled_read_poisoning_prevents_reads_and_writes() {
    let (mut raw, io) = tokio::io::duplex(128);
    raw.write_all(&2_u32.to_be_bytes()).await.unwrap();
    raw.write_all(&0_u64.to_be_bytes()).await.unwrap();
    raw.write_all(b"a").await.unwrap();
    let mut receiver = channel(io, false);
    {
        let read = receiver.read(64, |_| Ok(()));
        tokio::pin!(read);
        assert!(futures::poll!(&mut read).is_pending());
    }
    assert!(receiver.read(64, |_| Ok(())).await.is_err());
    assert!(receiver.write(b"reply").await.is_err());
}

struct ShortWriter {
    bytes: Vec<u8>,
    remaining: usize,
    fail: bool,
}
impl tokio::io::AsyncWrite for ShortWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        if self.fail {
            return std::task::Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if self.remaining == 0 {
            return std::task::Poll::Pending;
        }
        let count = bytes.len().min(self.remaining);
        self.bytes.extend_from_slice(&bytes[..count]);
        self.remaining -= count;
        std::task::Poll::Ready(Ok(count))
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn cancelled_and_failed_writes_poison_the_channel() {
    for fail in [false, true] {
        let mut sender = channel(
            ShortWriter {
                bytes: vec![],
                remaining: 5,
                fail,
            },
            true,
        );
        {
            let write = sender.write(b"payload");
            tokio::pin!(write);
            if fail {
                assert!(write.await.is_err());
            } else {
                assert!(futures::poll!(&mut write).is_pending());
            }
        }
        let written = sender.io.bytes.len();
        assert!(sender.write(b"second").await.is_err());
        assert_eq!(sender.io.bytes.len(), written);
    }
}

#[tokio::test]
async fn sequence_exhaustion_never_wraps_or_emits_another_record() {
    let mut sender = channel(Vec::new(), true);
    sender.send.sequence = u64::MAX - 1;
    sender.write(b"last").await.unwrap();
    let written = sender.io.len();
    assert!(sender.write(b"wrapped").await.is_err());
    assert_eq!(sender.io.len(), written);
    let mut receiver = channel(&sender.io[..], false);
    receiver.receive.sequence = u64::MAX - 1;
    assert_eq!(receiver.read(64, |_| Ok(())).await.unwrap().0, b"last");
    assert!(receiver.read(64, |_| Ok(())).await.is_err());
}

#[tokio::test]
async fn permits_are_retained_by_valid_frames_and_released_on_bad_authentication() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Permit(Arc<AtomicUsize>);
    impl Drop for Permit {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let released = Arc::new(AtomicUsize::new(0));
    let bytes = encoded(b"body", true).await;
    let mut receiver = channel(&bytes[..], false);
    let (_, permit) = receiver
        .read(64, |_| Ok(Permit(released.clone())))
        .await
        .unwrap();
    assert_eq!(released.load(Ordering::SeqCst), 0);
    drop(permit);
    assert_eq!(released.load(Ordering::SeqCst), 1);
    let mut changed = bytes;
    *changed.last_mut().unwrap() ^= 1;
    assert!(
        channel(&changed[..], false)
            .read(64, |_| Ok(Permit(released.clone())))
            .await
            .is_err()
    );
    assert_eq!(released.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn unsigned_frames_missing_keys_and_debug_never_expose_credentials() {
    let bytes = [2_u32.to_be_bytes().as_slice(), b"{}"].concat();
    assert!(
        channel(&bytes[..], false)
            .read(64, |_| Ok(()))
            .await
            .is_err()
    );
    for key in [None, Some("")] {
        let error = Connection::new(
            Vec::<u8>::new(),
            AuthenticatedPeer {
                peer: Peer::new(2, None, true),
                binding: [7; 32],
            },
            key,
            Listener::Raft,
            true,
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
    let sender = channel(Vec::<u8>::new(), true);
    let debug = format!("{sender:?}");
    assert!(!debug.contains(KEY));
    assert!(!debug.contains("binding"));
}

#[tokio::test]
async fn checked_write_revalidates_authority_before_sending() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (raw, accepted) = tokio::join!(
        tokio::net::TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let mut sender = channel(raw.unwrap(), true);
    let (peer, _) = accepted.unwrap();
    assert!(
        sender
            .write_checked(b"must not send", || async {
                Err(io::ErrorKind::PermissionDenied.into())
            })
            .await
            .is_err()
    );
    assert_eq!(
        peer.try_read(&mut [0; 64]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(sender.write(b"after denial").await.is_err());
}

#[tokio::test(start_paused = true)]
async fn read_timeout_discards_authority_to_reuse_the_channel() {
    let (_peer, io) = tokio::io::duplex(64);
    let mut receiver = channel(io, false);
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            receiver.read(64, |_| Ok(()))
        )
        .await
        .is_err()
    );
    assert!(receiver.write(b"after timeout").await.is_err());
}

#[tokio::test]
async fn record_encoding_matches_independent_python_vector() {
    let expected = "0000000200000000000000007b7de597c303a21d4cf541c52ec0097a54fcecce49df85102d9c8c39aaf4c743e775";
    let bytes: Vec<u8> = expected
        .as_bytes()
        .chunks_exact(2)
        .map(|part| u8::from_str_radix(std::str::from_utf8(part).unwrap(), 16).unwrap())
        .collect();
    assert_eq!(encoded(b"{}", true).await, bytes);
}

#[tokio::test(start_paused = true)]
async fn idle_timeout_and_trickled_frame_have_separate_budgets() {
    let (mut raw, io) = tokio::io::duplex(64);
    raw.write_u8(0).await.unwrap();
    let mut receiver = channel(io, false);
    let result = receiver
        .read_after_idle(
            64,
            |_| Ok(()),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(5),
        )
        .await;
    let error = result.unwrap_err().into_io();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(error.to_string().contains("frame read timed out"));
    let (_raw, io) = tokio::io::duplex(64);
    let mut receiver = channel(io, false);
    let result = receiver
        .read_after_idle(
            64,
            |_| Ok(()),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(5),
        )
        .await;
    assert!(
        result
            .unwrap_err()
            .into_io()
            .to_string()
            .contains("idle read timed out")
    );
}

#[tokio::test]
async fn idle_probe_discards_a_poisoned_or_unexpectedly_readable_channel() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (raw, accepted) = tokio::join!(
        tokio::net::TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let mut connection = channel(raw.unwrap(), true);
    let (mut peer, _) = accepted.unwrap();
    assert!(connection.idle_is_usable());
    peer.write_all(b"unexpected").await.unwrap();
    connection.io.readable().await.unwrap();
    assert!(!connection.idle_is_usable());
    assert!(connection.write(b"after queued bytes").await.is_err());
    assert!(!connection.idle_is_usable());
}

#[test]
fn single_tcp_frame_write_accepts_only_the_complete_frame() {
    require_complete_frame_write(13, 13).unwrap();

    let err = require_complete_frame_write(4, 13).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
}

#[tokio::test]
async fn completed_handshakes_protect_all_payload_families_in_both_directions() {
    for listener in [Listener::Raft, Listener::Submit] {
        let (a, b) = tokio::io::duplex(4096);
        let (client, server) = tokio::join!(
            crate::auth::connect(a, Peer::new(1, None, true), 2, Some(KEY), listener),
            crate::auth::accept(b, Peer::new(2, None, true), Some(KEY), listener),
        );
        let (mut client, mut server) = (client.unwrap(), server.unwrap());
        for operation in [
            "status",
            "pre_vote",
            "vote",
            "append_entries",
            "install_snapshot",
            "admission",
            "admission_control",
            "submit",
            "release",
        ] {
            let body = format!("{{\"{operation}\":{{\"value\":1}}}}").into_bytes();
            client.write(&body).await.unwrap();
            assert_eq!(server.read(4096, |_| Ok(())).await.unwrap().0, body);
            server.write(&body).await.unwrap();
            assert_eq!(client.read(4096, |_| Ok(())).await.unwrap().0, body);
        }
        assert_eq!(client.send.sequence, 9);
        assert_eq!(server.receive.sequence, 9);
    }
}

#[tokio::test]
async fn checked_record_allocation_overflow_fails_before_reservation() {
    let bytes = u32::MAX.to_be_bytes();
    let result = channel(bytes.as_slice(), false)
        .read(u32::MAX, |_| -> io::Result<()> {
            panic!("overflow must be rejected before reservation")
        })
        .await;
    assert!(
        result
            .unwrap_err()
            .into_io()
            .to_string()
            .contains("allocation length overflow")
    );
}

#[tokio::test(start_paused = true)]
async fn previous_version_is_rejected_before_proof_on_both_listeners() {
    for listener in [Listener::Raft, Listener::Submit] {
        let (mut sender, receiver) = tokio::io::duplex(128);
        sender.write_all(b"KAFDAUTH\x03").await.unwrap();
        let error = crate::auth::accept(receiver, Peer::new(2, None, true), Some(KEY), listener)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("invalid authentication version"));
    }
}

#[tokio::test(start_paused = true)]
async fn trickled_body_and_tag_cannot_extend_the_frame_deadline() {
    let bytes = encoded(b"abc", true).await;
    for cut in [13, 16] {
        let (mut raw, io) = tokio::io::duplex(64);
        raw.write_all(&bytes[..cut]).await.unwrap();
        let mut receiver = channel(io, false);
        let result = {
            let read = receiver.read_after_idle(
                64,
                |_| Ok(()),
                std::time::Duration::from_secs(60),
                std::time::Duration::from_secs(5),
            );
            tokio::pin!(read);
            assert!(futures::poll!(&mut read).is_pending());
            tokio::time::advance(std::time::Duration::from_secs(3)).await;
            raw.write_all(&bytes[cut..cut + 1]).await.unwrap();
            assert!(futures::poll!(&mut read).is_pending());
            tokio::time::advance(std::time::Duration::from_secs(2)).await;
            read.await
        };
        assert_eq!(
            result.unwrap_err().into_io().kind(),
            io::ErrorKind::TimedOut
        );
        assert!(receiver.write(b"after timeout").await.is_err());
    }
}
