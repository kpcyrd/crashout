use crate::Context;
use crate::config::{Recv, Step};
use crate::errors::*;
use crate::throttle;
use crate::tls;
use std::mem::DropGuard;
use std::ops::{ControlFlow, DerefMut};
use std::sync::Arc;
use tokio::io::{
    self, AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
    BufStream,
};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::{JoinSet, yield_now};
use tokio::time::{self, Duration, timeout};

const SPAWN_RATE: Duration = Duration::from_millis(1);
// The host is considered alive if the connection didn't get closed during this time
// If a server ran out of file descriptors, it may SYN-ACK, then immediately close the connection
const ALIVENESS_CUTOFF: Duration = Duration::from_millis(150);

#[derive(PartialEq)]
pub enum Exit {
    Rejected,
    Accepted,
}

trait AsyncStream: AsyncBufRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncBufRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
type DynStream<'a> = Box<dyn AsyncStream + 'a>;

async fn run_step<'a>(
    mut socket: DynStream<'a>,
    throttles: &mut Vec<throttle::Control>,
    step: &Step,
    ctx: &Arc<Context>,
) -> Result<(DynStream<'a>, ControlFlow<()>)> {
    match step {
        Step::Send(data) => {
            socket.write_all(data.as_bytes()).await?;
            socket.flush().await?;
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
        Step::Throttle(throttle) => {
            let throttled = throttle::Stream::new(socket, throttle.clone());
            throttles.push(throttled.control());
            socket = Box::new(BufStream::new(throttled));
        }
        Step::Unthrottle => {
            if let Some(throttle) = throttles.pop() {
                throttle.disable();
            }
        }
        Step::Tls { sni, skip_verify } => {
            let tls = tls::negotiate(socket, sni.as_deref(), *skip_verify, ctx).await?;
            socket = Box::new(BufStream::new(tls));
        }
        Step::Sleep(time) => {
            let duration = time.to_duration();
            time::sleep(duration).await;
        }
        Step::Shutdown => {
            socket.shutdown().await?;
        }
        Step::Disconnect => return Ok((socket, ControlFlow::Break(()))),
        Step::Loop(steps) => loop {
            for step in steps {
                let (new_socket, control) =
                    Box::pin(async { run_step(socket, throttles, step, ctx).await }).await?;
                socket = new_socket;
                if let ControlFlow::Break(value) = control {
                    return Ok((socket, ControlFlow::Break(value)));
                }
            }
        },
    }

    Ok((socket, ControlFlow::Continue(())))
}

async fn task_connected(mut socket: DynStream<'_>, ctx: Arc<Context>) -> Result<()> {
    let mut throttles = Vec::new();
    for step in &ctx.config.steps {
        let (new_socket, control) = run_step(socket, &mut throttles, step, &ctx).await?;
        socket = new_socket;
        if let ControlFlow::Break(value) = control {
            return Ok(value);
        }
    }

    // Slowly read from the socket to check if we got disconnected
    wait_until_fin(&mut socket).await
}

async fn recv_until<R: AsyncBufRead + Unpin>(reader: &mut R, needle: &[u8]) -> io::Result<()> {
    if needle.is_empty() {
        return Ok(());
    }

    // Use the Knuth-Morris-Pratt algorithm to efficiently search for the needle
    // in the stream, even across buffer boundaries.
    //
    // This is something like strstr() would do internally, but we need to handle the case when
    // we need to fetch the next buffer and resume our search. Since KMP never backtracks, we don't
    // need to keep a copy around, making the search zero-copy.

    // Build the prefix suffix table, to track overlapping prefixes without rescanning
    let mut prefixes = vec![0; needle.len()];
    let mut matched = 0;
    for i in 1..needle.len() {
        while matched > 0 && needle[i] != needle[matched] {
            matched = prefixes[matched - 1];
        }
        if needle[i] == needle[matched] {
            matched += 1;
        }
        prefixes[i] = matched;
    }

    // Run the search, transparently switch to the next buffer when necessary
    // Only backtrack the search needle, but never the stream itself
    matched = 0;
    loop {
        let (consumed, found) = {
            let buf = reader.fill_buf().await?;
            if buf.is_empty() {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }

            let mut consumed = 0;
            for byte in buf {
                // Didn't match, backtrack the needle using the prefix table
                while matched > 0 && *byte != needle[matched] {
                    matched = prefixes[matched - 1];
                }
                // Matched, advance the needle
                if *byte == needle[matched] {
                    matched += 1;
                }
                consumed += 1;
                // Needle fully matched
                if matched == needle.len() {
                    break;
                }
            }
            // Return how many bytes we consumed, and whether we found the needle
            (consumed, matched == needle.len())
        };
        // Remove the bytes we processed from the BufReader
        reader.consume(consumed);
        if found {
            return Ok(());
        }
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

    let task = task_connected(Box::new(BufStream::new(socket.deref_mut())), ctx);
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
                        // If the attempt was rejected, increment the rejected counter
                        if exit == Exit::Rejected {
                            ctx.incr_rejected();
                        }

                        health_tx.send(exit).ok();
                    }
                    Ok(None) => {
                        // Task has already reported itself, report a close
                        ctx.incr_closed();
                    }
                    Err(_) => {
                        // A task has panicked, ignore
                    }
                }
            }
            // After a tiny delay, if we have capacity, try to schedule, else wait for another event
            _ = time::sleep(SPAWN_RATE), if ctx.has_capacity(&tasks) => {
                continue;
            }
            // Wait for an unpause event
            _ = ctx.wait_unpause() => {
                continue;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::Args;
    use crate::config::Config;
    use std::io::Cursor;
    use std::pin::Pin;
    use std::task::{Context as TaskContext, Poll};
    use tokio::io::{BufReader, ReadBuf};

    fn ctx(config: Config) -> Arc<Context> {
        let ctx = Context::new(
            &Args {
                config: None,
                limit: 10,
                tls: false,
                data: None,
                target: "127.0.0.1:1234".parse().unwrap(),
                server_name: None,
            },
            config,
        )
        .unwrap();
        Arc::new(ctx)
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
        let (socket, mut peer) = tokio::io::duplex(16);
        let steps = vec![Step::Send("hello".into()), Step::Disconnect];
        let mut socket = BufStream::new(socket);

        task_connected(Box::new(&mut socket), ctx(Config { steps }))
            .await
            .unwrap();
        socket.write_all(b"!").await.unwrap();
        socket.flush().await.unwrap();
        drop(socket);

        let mut received = [0; 6];
        peer.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"hello!");
    }

    fn write_limit() -> crate::config::Throttle {
        crate::config::Throttle {
            reads: None,
            writes: Some(throttle::Config {
                bytes: 1,
                time: crate::config::Time { sec: 60, ms: 0 },
            }),
        }
    }

    #[tokio::test]
    async fn unthrottle_removes_latest_limit_but_keeps_earlier_limit() {
        let (socket, mut peer) = tokio::io::duplex(16);
        peer.write_all(b"xy").await.unwrap();
        let read_limit = crate::config::Throttle {
            reads: write_limit().writes,
            writes: None,
        };
        let steps = vec![
            Step::Throttle(read_limit),
            Step::Recv(Recv::Exact("x".into())),
            Step::Throttle(write_limit()),
            Step::Send("a".into()),
            Step::Unthrottle,
            Step::Send("bc".into()),
            Step::Recv(Recv::Exact("y".into())),
            Step::Disconnect,
        ];
        let task = task_connected(Box::new(BufStream::new(socket)), ctx(Config { steps }));
        tokio::pin!(task);

        let mut received = [0; 3];
        tokio::select! {
            result = &mut task => panic!("task completed before the earlier limit blocked: {result:?}"),
            result = time::timeout(Duration::from_secs(1), peer.read_exact(&mut received)) => {
                result.unwrap().unwrap();
            }
        }
        assert_eq!(&received, b"abc");
        assert!(
            time::timeout(Duration::from_millis(50), &mut task)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn repeated_unthrottle_removes_all_limits() {
        let (socket, mut peer) = tokio::io::duplex(16);
        let steps = vec![
            Step::Unthrottle,
            Step::Send("a".into()),
            Step::Throttle(write_limit()),
            Step::Throttle(write_limit()),
            Step::Send("b".into()),
            Step::Unthrottle,
            Step::Unthrottle,
            Step::Unthrottle,
            Step::Send("cde".into()),
            Step::Disconnect,
        ];
        time::timeout(
            Duration::from_secs(1),
            task_connected(Box::new(BufStream::new(socket)), ctx(Config { steps })),
        )
        .await
        .unwrap()
        .unwrap();
        let mut received = [0; 5];
        peer.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"abcde");
    }

    #[tokio::test]
    async fn unthrottle_preserves_buffered_reads() {
        let (socket, mut peer) = tokio::io::duplex(32);
        peer.write_all(b"first\nsecond").await.unwrap();
        let steps = vec![
            Step::Throttle(write_limit()),
            Step::Recv(Recv::Until("\n".into())),
            Step::Unthrottle,
            Step::Recv(Recv::Exact("second".into())),
            Step::Disconnect,
        ];
        time::timeout(
            Duration::from_secs(1),
            task_connected(Box::new(BufStream::new(socket)), ctx(Config { steps })),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn recv_until_matches_across_reads() {
        let mut reader = BufReader::new(Chunks::new(&[b"prefix ab", b"ab", b"abac suffix"]));
        recv_until(&mut reader, b"ababac").await.unwrap();
        let mut remaining = Vec::new();
        reader.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b" suffix");
    }

    #[tokio::test]
    async fn recv_until_matches_needle_longer_than_buffer() {
        let needle = "a".repeat(300) + "b";
        let data = format!("prefix {needle} suffix");
        let mut reader = BufReader::with_capacity(8, Cursor::new(data));
        recv_until(&mut reader, needle.as_bytes()).await.unwrap();
        let mut remaining = Vec::new();
        reader.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b" suffix");
    }

    #[tokio::test]
    async fn recv_until_stops_at_eof_without_matching_stale_bytes() {
        let mut reader = BufReader::new(Chunks::new(&[b"abcdefghijklmnop", b"q"]));
        let err = recv_until(&mut reader, b"qbc").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn recv_until_accepts_empty_needle() {
        let mut reader = Cursor::new(b"untouched");
        recv_until(&mut reader, b"").await.unwrap();
        let mut remaining = Vec::new();
        reader.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b"untouched");
    }

    #[tokio::test]
    async fn recv_until_preserves_buffered_data_for_following_steps() {
        let (stream, mut peer) = tokio::io::duplex(64);
        peer.write_all(b"first\r\nsecond\r\nlast").await.unwrap();
        let mut reader = BufStream::new(stream);

        recv_until(&mut reader, b"\r\n").await.unwrap();
        recv_until(&mut reader, b"\r\n").await.unwrap();

        let mut remaining = [0; 4];
        reader.read_exact(&mut remaining).await.unwrap();
        assert_eq!(&remaining, b"last");
    }
}
