//! Connection-bound records, verified before exposing payload bytes.
use super::{AuthenticatedPeer, Listener, Peer, VERSION, invalid};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const OVERHEAD: u32 = 40;

struct Directional {
    prefix: Hmac<Sha256>,
    sequence: u64,
}

impl Directional {
    fn new(secret: &str, listener: Listener, direction: u8, binding: [u8; 32]) -> io::Result<Self> {
        let mut prefix = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
            .map_err(|_| invalid("invalid record authentication key"))?;
        prefix.update(b"keepafloatd-record\0");
        prefix.update(&[VERSION, listener as u8, direction]);
        prefix.update(&binding);
        Ok(Self {
            prefix,
            sequence: 0,
        })
    }

    fn available(&self) -> io::Result<()> {
        self.sequence
            .checked_add(1)
            .map(|_| ())
            .ok_or_else(|| invalid("record sequence exhausted"))
    }

    fn mac(&self, length: u32, payload: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.prefix.clone();
        mac.update(&self.sequence.to_be_bytes());
        mac.update(&length.to_be_bytes());
        mac.update(payload);
        mac
    }

    fn advance(&mut self) -> io::Result<()> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| invalid("record sequence exhausted"))?;
        Ok(())
    }
}

pub(crate) struct Connection<S> {
    io: S,
    pub(crate) peer: Peer,
    pub(crate) binding: [u8; 32],
    send: Directional,
    receive: Directional,
    poisoned: bool,
}

impl<S> std::fmt::Debug for Connection<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("peer_id", &self.peer.id)
            .field("usable", &!self.poisoned)
            .finish_non_exhaustive()
    }
}

impl<S> Connection<S> {
    pub(super) fn new(
        io: S,
        authenticated: AuthenticatedPeer,
        secret: Option<&str>,
        listener: Listener,
        initiator: bool,
    ) -> io::Result<Self> {
        let secret = secret
            .filter(|key| !key.is_empty())
            .ok_or_else(|| invalid("record authentication requires a cluster secret"))?;
        let direction = if initiator { 1 } else { 2 };
        Ok(Self {
            io,
            peer: authenticated.peer,
            binding: authenticated.binding,
            send: Directional::new(secret, listener, direction, authenticated.binding)?,
            receive: Directional::new(secret, listener, 3 - direction, authenticated.binding)?,
            poisoned: false,
        })
    }

    fn start(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "record channel is unusable",
            ));
        }
        // #53: cancellation must not leave a partially consumed record reusable.
        self.poisoned = true;
        Ok(())
    }

    fn encode(&self, payload: &[u8]) -> io::Result<Vec<u8>> {
        self.send.available()?;
        let length = u32::try_from(payload.len())
            .map_err(|_| invalid("record payload length exceeds u32"))?;
        let capacity = payload
            .len()
            .checked_add(44)
            .ok_or_else(|| invalid("record length overflow"))?;
        let mut bytes = Vec::with_capacity(capacity);
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(&self.send.sequence.to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&self.send.mac(length, payload).finalize().into_bytes());
        Ok(bytes)
    }

    fn sent(&mut self) -> io::Result<()> {
        self.send.advance()?;
        self.poisoned = false;
        Ok(())
    }
}

impl<S: AsyncRead + Unpin> Connection<S> {
    pub(crate) async fn read<P>(
        &mut self,
        max_frame_bytes: u32,
        reserve: impl FnOnce(u32) -> io::Result<P>,
    ) -> Result<(Vec<u8>, P), crate::frame::ReadError> {
        self.start()?;
        self.read_started(max_frame_bytes, reserve, None).await
    }

    pub(crate) async fn read_after_idle<P>(
        &mut self,
        max_frame_bytes: u32,
        reserve: impl FnOnce(u32) -> io::Result<P>,
        idle: std::time::Duration,
        frame: std::time::Duration,
    ) -> Result<(Vec<u8>, P), crate::frame::ReadError> {
        self.start()?;
        let first = tokio::time::timeout(idle, self.io.read_u8())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "raft idle read timed out"))??;
        tokio::time::timeout(
            frame,
            self.read_started(max_frame_bytes, reserve, Some(first)),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("frame read timed out after {}ms", frame.as_millis()),
            )
        })?
    }

    async fn read_started<P>(
        &mut self,
        max_frame_bytes: u32,
        reserve: impl FnOnce(u32) -> io::Result<P>,
        first: Option<u8>,
    ) -> Result<(Vec<u8>, P), crate::frame::ReadError> {
        self.receive.available()?;
        let mut prefix = [0; 4];
        if let Some(first) = first {
            prefix[0] = first;
            self.io.read_exact(&mut prefix[1..]).await?;
        } else {
            self.io.read_exact(&mut prefix).await?;
        }
        let length = u32::from_be_bytes(prefix);
        if length > max_frame_bytes {
            return Err(crate::frame::ReadError::TooLarge {
                length,
                max_frame_bytes,
            });
        }
        let reserved = length
            .checked_add(OVERHEAD)
            .ok_or_else(|| invalid("record allocation length overflow"))?;
        let permit = reserve(reserved)?;
        let sequence = self.io.read_u64().await?;
        if sequence != self.receive.sequence {
            return Err(invalid("record sequence mismatch").into());
        }
        let mut payload = vec![0; length as usize];
        self.io.read_exact(&mut payload).await?;
        let mut tag = [0; 32];
        self.io.read_exact(&mut tag).await?;
        self.receive
            .mac(length, &payload)
            .verify_slice(&tag)
            .map_err(|_| invalid("record authentication mismatch"))?;
        self.receive.advance()?;
        self.poisoned = false;
        Ok((payload, permit))
    }
}

impl<S: AsyncWrite + Unpin> Connection<S> {
    pub(crate) async fn write(&mut self, payload: &[u8]) -> io::Result<()> {
        self.start()?;
        let frame = self.encode(payload)?;
        self.io.write_all(&frame).await?;
        self.sent()
    }
}

impl Connection<tokio::net::TcpStream> {
    pub(crate) fn idle_is_usable(&mut self) -> bool {
        if self.poisoned {
            return false;
        }
        let usable = matches!(self.io.try_read(&mut [0; 1]), Err(error) if error.kind() == io::ErrorKind::WouldBlock);
        self.poisoned = !usable;
        usable
    }

    pub(crate) async fn write_checked<F>(
        &mut self,
        payload: &[u8],
        check: impl Fn() -> F,
    ) -> io::Result<()>
    where
        F: std::future::Future<Output = io::Result<()>>,
    {
        self.start()?;
        let frame = self.encode(payload)?;
        loop {
            self.io.writable().await?;
            check().await?;
            match self.io.try_write(&frame) {
                Ok(written) => {
                    require_complete_frame_write(written, frame.len())?;
                    return self.sent();
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
#[path = "record_tests.rs"]
mod tests;

#[cfg(test)]
impl<S> Connection<S> {
    pub(crate) fn test_raw(&self) -> &S {
        &self.io
    }
    pub(crate) fn test_raw_mut(&mut self) -> &mut S {
        &mut self.io
    }
}

fn require_complete_frame_write(written: usize, expected: usize) -> io::Result<()> {
    if written == expected {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "incomplete record write; dropping channel",
        ))
    }
}
