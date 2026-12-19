use crate::config::Time;
use serde::Deserialize;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{self, AsyncRead, AsyncWrite};
use tokio::time::{self, Sleep};

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct Config {
    pub reads: Option<Throttle>,
    pub writes: Option<Throttle>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Throttle {
    pub bytes: usize,
    #[serde(flatten)]
    pub time: Time,
}

pub struct Stream<RW> {
    inner: Reader<Writer<RW>>,
}

impl<RW> Stream<RW> {
    pub fn new(inner: RW, throttle: Config) -> Self {
        Self {
            inner: Reader::new(Writer::new(inner, throttle.writes), throttle.reads),
        }
    }
}

impl<RW: AsyncRead + Unpin> AsyncRead for Stream<RW> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Stream<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

pub struct Reader<R> {
    inner: R,
    throttle: Option<Throttle>,
    sleep: Option<Pin<Box<Sleep>>>,
    permitted_bytes: usize,
}

impl<R> Reader<R> {
    pub fn new(inner: R, throttle: Option<Throttle>) -> Self {
        let permitted_bytes = throttle.as_ref().map(|t| t.bytes).unwrap_or(usize::MAX);
        Self {
            inner,
            throttle,
            sleep: None,
            permitted_bytes,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Reader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();

        if this.permitted_bytes == 0
            && let Some(throttle) = &this.throttle
        {
            let sleep = this
                .sleep
                .get_or_insert_with(|| Box::pin(time::sleep(throttle.time.to_duration())));

            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }

            this.sleep = None;
            this.permitted_bytes = throttle.bytes;
        }

        let limit = buf.remaining().min(this.permitted_bytes);

        let (result, n) = {
            let mut limited = io::ReadBuf::new(buf.initialize_unfilled_to(limit));
            let result = Pin::new(&mut this.inner).poll_read(cx, &mut limited);
            (result, limited.filled().len())
        };

        match result {
            Poll::Ready(Ok(())) => {
                buf.advance(n);
                this.permitted_bytes = this.permitted_bytes.saturating_sub(n);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Reader<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

pub struct Writer<W> {
    inner: W,
    throttle: Option<Throttle>,
    sleep: Option<Pin<Box<Sleep>>>,
    permitted_bytes: usize,
}

impl<W> Writer<W> {
    pub fn new(inner: W, throttle: Option<Throttle>) -> Self {
        let permitted_bytes = throttle.as_ref().map(|t| t.bytes).unwrap_or(usize::MAX);
        Self {
            inner,
            throttle,
            sleep: None,
            permitted_bytes,
        }
    }
}

impl<W: AsyncRead + Unpin> AsyncRead for Writer<W> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Writer<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();

        if this.permitted_bytes == 0
            && let Some(throttle) = &this.throttle
        {
            let sleep = this
                .sleep
                .get_or_insert_with(|| Box::pin(time::sleep(throttle.time.to_duration())));

            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }

            this.sleep = None;
            this.permitted_bytes = throttle.bytes;
        }

        let buf = &buf[..buf.len().min(this.permitted_bytes)];

        match Pin::new(&mut this.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(n)) => {
                this.permitted_bytes = this.permitted_bytes.saturating_sub(n);
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::Duration;

    #[tokio::test]
    async fn stream_reads_and_writes() {
        let (inner, mut peer) = io::duplex(16);
        let mut stream = Stream::new(inner, Config::default());

        peer.write_all(b"hello").await.unwrap();
        peer.shutdown().await.unwrap();
        let mut received = Vec::new();
        stream.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"hello");

        stream.write_all(b"world").await.unwrap();
        stream.flush().await.unwrap();
        stream.shutdown().await.unwrap();
        let mut received = Vec::new();
        peer.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"world");
    }

    #[tokio::test]
    async fn test_throttle_reader() {
        let data = "hello world";
        let mut reader = Reader::new(
            data.as_bytes(),
            Some(Throttle {
                bytes: 2,
                time: Time { sec: 0, ms: 256 },
            }),
        );

        let mut buf = [0u8; 64];
        // First read goes through immediately
        let n = time::timeout(Duration::from_millis(100), reader.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"he");

        // Second read is delayed
        assert!(
            time::timeout(Duration::from_millis(100), reader.read(&mut buf))
                .await
                .is_err()
        );

        // Read goes through after delay is over
        let n = time::timeout(Duration::from_millis(200), reader.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"ll");
    }

    #[tokio::test]
    async fn test_throttle_reader_unlimited() {
        let data = "hello world";
        let mut reader = Reader::new(data.as_bytes(), None);

        let mut buf = [0u8; 64];
        let n = reader.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"hello world");
    }

    #[tokio::test]
    async fn test_throttle_read_to_end() {
        let mut reader = Reader::new(
            "hello world".as_bytes(),
            Some(Throttle {
                bytes: 1,
                time: Time { sec: 0, ms: 1 },
            }),
        );

        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, b"hello world");
    }

    #[tokio::test]
    async fn test_throttle_writer() {
        let mut buf = Vec::new();
        let mut writer = Writer::new(
            &mut buf,
            Some(Throttle {
                bytes: 2,
                time: Time { sec: 0, ms: 256 },
            }),
        );

        let data = "hello world".as_bytes();

        // First write goes through immediately
        let n = time::timeout(Duration::from_millis(100), writer.write(data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 2);
        assert_eq!(writer.inner.as_slice(), b"he");
        let data = &data[n..];

        // Second write is delayed
        assert!(
            time::timeout(Duration::from_millis(100), writer.write(data))
                .await
                .is_err()
        );

        // Write goes through after delay is over
        let n = time::timeout(Duration::from_millis(200), writer.write(data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 2);
        assert_eq!(writer.inner.as_slice(), b"hell");
    }

    #[tokio::test]
    async fn test_throttle_writer_unlimited() {
        let mut buf = Vec::new();
        let mut writer = Writer::new(&mut buf, None);

        let n = writer.write(b"hello world").await.unwrap();
        assert_eq!(n, 11);
        assert_eq!(writer.inner.as_slice(), b"hello world");
    }

    #[tokio::test]
    async fn test_throttle_write_all() {
        let mut buf = Vec::new();
        let mut writer = Writer::new(
            &mut buf,
            Some(Throttle {
                bytes: 1,
                time: Time { sec: 0, ms: 1 },
            }),
        );

        writer.write_all(b"hello world").await.unwrap();
        assert_eq!(writer.inner.as_slice(), b"hello world");
    }
}
