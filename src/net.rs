use crate::Context;
use crate::config::{Recv, Step};
use crate::errors::*;
use rustls_platform_verifier::BuilderVerifierExt;
use std::mem::DropGuard;
use std::ops::DerefMut;
use std::sync::Arc;
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::{JoinSet, yield_now};
use tokio::time::{self, Duration, timeout};
use tokio_rustls::{
    TlsConnector,
    client::TlsStream,
    rustls::{
        ClientConfig, DEFAULT_VERSIONS, crypto::aws_lc_rs::default_provider, pki_types::ServerName,
    },
};

const SPAWN_RATE: Duration = Duration::from_millis(1);
// The host is considered alive if the connection didn't get closed during this time
// If a server ran out of file descriptors, it may SYN-ACK, then immediately close the connection
const ALIVENESS_CUTOFF: Duration = Duration::from_millis(150);

pub enum Exit {
    Rejected,
    Accepted,
}

trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
type DynStream<'a> = Box<dyn AsyncStream + 'a>;

async fn task_connected(mut socket: DynStream<'_>, ctx: Arc<Context>) -> Result<()> {
    for step in &ctx.config.steps {
        match step {
            Step::Send(data) => {
                socket.write_all(data.as_bytes()).await?;
            }
            Step::Recv(Recv::Until(recv)) => {
                recv_until(&mut socket, recv.as_bytes()).await?;
            }
            Step::Recv(Recv::Exact(recv)) => {
                let mut buf = vec![0u8; recv.len()];
                socket.read_exact(&mut buf).await?;
                if buf != recv.as_bytes() {
                    bail!("Unexpected data received");
                }
            }
            Step::Throttle { reads, writes } => todo!(),
            Step::Tls { sni } => {
                let tls = rustls(socket, sni.as_deref()).await?;
                socket = Box::new(tls);
            }
            Step::Sleep { sec, ms } => {
                let duration = Duration::from_secs(*sec) + Duration::from_millis(*ms);
                time::sleep(duration).await;
            }
            Step::Shutdown => {
                socket.shutdown().await?;
            }
            Step::Disconnect => return Ok(()),
        }
    }

    // Slowly read from the socket to check if we got disconnected
    wait_until_fin(&mut socket).await
}

async fn rustls<T: AsyncRead + AsyncWrite + Unpin>(
    stream: T,
    sni: Option<&str>,
) -> Result<TlsStream<T>> {
    let mut config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(DEFAULT_VERSIONS)
        .unwrap()
        .with_platform_verifier()
        .unwrap()
        .with_no_client_auth();

    let domain = if let Some(sni) = sni {
        sni
    } else {
        config.enable_sni = false;
        "localhost"
    };

    let domain = ServerName::try_from(domain)?.to_owned();

    let connector = TlsConnector::from(Arc::new(config));
    let stream = connector.connect(domain, stream).await?;

    Ok(stream)
}

async fn recv_until<R: AsyncRead + Unpin>(reader: &mut R, needle: &[u8]) -> io::Result<()> {
    if needle.is_empty() {
        return Ok(());
    }

    let mut buf = [0u8; 256];
    let mut pending = Vec::new();
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        pending.extend_from_slice(&buf[..n]);
        if pending.windows(needle.len()).any(|window| window == needle) {
            return Ok(());
        }
        let discard = pending.len().saturating_sub(needle.len() - 1);
        pending.drain(..discard);
    }
}

async fn wait_until_fin<R: AsyncRead + Unpin>(reader: &mut R) -> Result<()> {
    let mut buf = [0u8; 16];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    Ok(())
}

async fn task(ctx: Arc<Context>, health_tx: mpsc::UnboundedSender<Exit>) -> Option<Exit> {
    // We have already checked if we are paused before starting the task
    // No need to check again before actually writing data
    ctx.incr_syn();
    let socket = TcpStream::connect(&ctx.target).await;
    ctx.decr_syn();
    let Ok(socket) = socket else {
        return Some(Exit::Rejected);
    };
    ctx.incr_estab();
    let mut socket = {
        let ctx = ctx.clone();
        DropGuard::new(socket, move |_| {
            ctx.decr_estab();
        })
    };

    let task = task_connected(Box::new(socket.deref_mut()), ctx);
    tokio::pin!(task);

    // If the task completes before the aliveness cutoff, the host is considered rejected
    if timeout(ALIVENESS_CUTOFF, &mut task).await.is_ok() {
        return Some(Exit::Rejected);
    }

    // If the task is still around, report it as accepted
    health_tx.send(Exit::Accepted).ok();

    // Let the task complete
    task.await.ok();

    // We already reported the status
    None
}

pub async fn run(ctx: &Arc<Context>, health_tx: mpsc::UnboundedSender<Exit>) -> ! {
    let mut tasks = JoinSet::new();

    loop {
        // Always make sure the UI task gets a chance to quit
        yield_now().await;

        if ctx.has_capacity(&tasks) {
            tasks.spawn(task(ctx.clone(), health_tx.clone()));
        }

        tokio::select! {
            Some(exit) = tasks.join_next() => {
                // If an exit value is returned, send it to the health channel
                // If there's no exit value, the task has already reported itself
                match exit {
                    Ok(Some(exit)) => {
                        health_tx.send(exit).ok();
                    }
                    Ok(None) => {
                        // Task has already reported itself, nothing to do
                    }
                    Err(_) => {
                        // A task has panicked, ignore
                    }
                }
            }
            _ = time::sleep(SPAWN_RATE), if ctx.has_capacity(&tasks) => {
                continue;
            }
            else => {
                // Slight delay to prevent busy looping
                // TODO: this should be an actual wakeup mechanism instead of polling with sleep
                time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::Args;
    use crate::config::Config;
    use std::pin::Pin;
    use std::task::{Context as TaskContext, Poll};
    use tokio::io::ReadBuf;

    fn ctx(config: Config) -> Arc<Context> {
        Arc::new(Context::new(
            &Args {
                config: None,
                limit: 10,
                target: "127.0.0.1:1234".parse().unwrap(),
            },
            config,
        ))
    }

    struct Chunks<'a> {
        chunks: &'a [&'a [u8]],
        index: usize,
        offset: usize,
    }

    impl<'a> Chunks<'a> {
        fn new(chunks: &'a [&'a [u8]]) -> Self {
            Self {
                chunks,
                index: 0,
                offset: 0,
            }
        }
    }

    impl AsyncRead for Chunks<'_> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut TaskContext<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if let Some(&chunk) = self.chunks.get(self.index) {
                let n = (chunk.len() - self.offset).min(buf.remaining());
                buf.put_slice(&chunk[self.offset..self.offset + n]);
                self.offset += n;
                if self.offset == chunk.len() {
                    self.index += 1;
                    self.offset = 0;
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn task_connected_accepts_borrowed_stream() {
        let (mut socket, mut peer) = tokio::io::duplex(16);
        let steps = vec![Step::Send("hello".into()), Step::Disconnect];

        task_connected(Box::new(&mut socket), ctx(Config { steps }))
            .await
            .unwrap();
        socket.write_all(b"!").await.unwrap();

        let mut received = [0; 6];
        peer.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"hello!");
    }

    #[tokio::test]
    async fn recv_until_matches_across_reads() {
        let mut reader = Chunks::new(&[b"prefix ab", b"ab", b"ac suffix"]);
        recv_until(&mut reader, b"ababac").await.unwrap();
    }

    #[tokio::test]
    async fn recv_until_matches_needle_longer_than_buffer() {
        let mut reader = Chunks::new(&[b"prefix 12345678901234567890 suffix"]);
        recv_until(&mut reader, b"12345678901234567890")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn recv_until_stops_at_eof_without_matching_stale_bytes() {
        let mut reader = Chunks::new(&[b"abcdefghijklmnop", b"q"]);
        let err = recv_until(&mut reader, b"qbc").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn recv_until_accepts_empty_needle() {
        let mut reader = tokio::io::empty();
        recv_until(&mut reader, b"").await.unwrap();
    }
}
