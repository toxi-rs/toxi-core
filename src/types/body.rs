//! The body type and the error it can fail with.

use bytes::Bytes;
use http_body_util::combinators::BoxBody as HttpBoxBody;

/// How many chunks a [`Body::channel`] holds before the sender waits.
const CHANNEL_DEPTH: usize = 16;

/// Why a body stopped early.
///
/// A body that ends normally and a body that fails are different things on
/// the wire: the first gets its terminator, the second withholds it and the
/// connection closes, so the client sees a truncated transfer rather than a
/// short but complete one.
///
/// Build one with [`BodyError::new`], from anything that is already an
/// error or from a string.
pub struct BodyError(Repr);

enum Repr {
    Hyper(hyper::Error),
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl BodyError {
    /// Wrap an error, or a message.
    ///
    /// ```rust
    /// use toxi_core::BodyError;
    ///
    /// let from_text = BodyError::new("the export cursor went away");
    /// let from_error = BodyError::new(std::io::Error::other("the cursor went away"));
    /// # let _ = (from_text, from_error);
    /// ```
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        BodyError(Repr::Other(error.into()))
    }

    /// The hyper error underneath, if that is what this is.
    pub fn as_hyper(&self) -> Option<&hyper::Error> {
        match &self.0 {
            Repr::Hyper(e) => Some(e),
            Repr::Other(_) => None,
        }
    }
}

impl From<hyper::Error> for BodyError {
    fn from(e: hyper::Error) -> Self {
        BodyError(Repr::Hyper(e))
    }
}

impl From<std::convert::Infallible> for BodyError {
    fn from(e: std::convert::Infallible) -> Self {
        match e {}
    }
}

impl From<std::io::Error> for BodyError {
    fn from(e: std::io::Error) -> Self {
        BodyError(Repr::Other(Box::new(e)))
    }
}

impl From<crate::error::Error> for BodyError {
    fn from(e: crate::error::Error) -> Self {
        BodyError(Repr::Other(Box::new(e)))
    }
}

impl std::fmt::Display for BodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Repr::Hyper(e) => write!(f, "{e}"),
            Repr::Other(e) => write!(f, "{e}"),
        }
    }
}

impl std::fmt::Debug for BodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Repr::Hyper(e) => write!(f, "BodyError({e:?})"),
            Repr::Other(e) => write!(f, "BodyError({e:?})"),
        }
    }
}

impl std::error::Error for BodyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.0 {
            Repr::Hyper(e) => Some(e),
            Repr::Other(e) => Some(e.as_ref()),
        }
    }
}

/// The receiving half of [`Body::channel`] was dropped, so nothing is
/// reading. Usually the client hung up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyClosed;

impl std::fmt::Display for BodyClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("nobody is reading this body any more")
    }
}

impl std::error::Error for BodyClosed {}

type Chunk = std::result::Result<Bytes, BodyError>;

/// The writing half of [`Body::channel`].
///
/// Dropping it ends the body cleanly. [`abort`](Self::abort) ends it as a
/// failure instead, which is what a handler wants when the thing producing
/// the bytes died halfway.
pub struct BodySender(tokio::sync::mpsc::Sender<Chunk>);

impl BodySender {
    /// Hand over the next chunk, waiting if the reader is behind.
    pub async fn send(&self, chunk: impl Into<Bytes>) -> std::result::Result<(), BodyClosed> {
        self.0
            .send(std::result::Result::Ok(chunk.into()))
            .await
            .map_err(|_| BodyClosed)
    }

    /// Hand over the next chunk, or give up if the queue is full.
    pub fn try_send(&self, chunk: impl Into<Bytes>) -> std::result::Result<(), BodyClosed> {
        self.0
            .try_send(std::result::Result::Ok(chunk.into()))
            .map_err(|_| BodyClosed)
    }

    /// End the body as a failure.
    ///
    /// The client is left with a transfer that never terminated, which is
    /// the only way HTTP/1.1 has of saying "this is short". `curl` exits
    /// 18, a browser fires `error` on the EventSource, and a reader that
    /// checks for a clean end sees one is missing.
    pub async fn abort(self, error: impl Into<BodyError>) {
        let _ = self.0.send(std::result::Result::Err(error.into())).await;
    }

    /// Whether anything is still reading.
    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}

/// The body carried by every Toxi request and response.
///
/// This used to be `BoxBody`, a trait object, which meant hyper's incoming body
/// was boxed on the way in and every response body was boxed on the way out -
/// two heap allocations per request before a handler did anything. The common
/// cases are an empty body, some bytes we already have, or hyper's own stream,
/// so they are variants instead. `Boxed` is still there for anything else.
#[derive(Default)]
pub enum Body {
    /// No body at all.
    #[default]
    Empty,
    /// Bytes already in hand, handed over in one frame.
    Full(Option<Bytes>),
    /// Hyper's incoming request body, passed through untouched.
    Incoming(hyper::body::Incoming),
    /// Chunks arriving from a [`BodySender`].
    Channel(tokio::sync::mpsc::Receiver<Chunk>),
    /// A body that is only a failure, from [`Body::fail`].
    Failed(Option<BodyError>),
    /// Anything else, for the cases the variants above do not cover.
    Boxed(HttpBoxBody<Bytes, BodyError>),
}

impl Body {
    /// An empty body.
    pub fn empty() -> Self {
        Body::Empty
    }

    /// Hyper's incoming body, without boxing it.
    pub fn incoming(body: hyper::body::Incoming) -> Self {
        Body::Incoming(body)
    }

    /// Wrap any other body. Allocates; the variants above do not.
    pub fn new<B>(body: B) -> Self
    where
        B: http_body::Body<Data = Bytes> + Send + Sync + 'static,
        B::Error: Into<BodyError>,
    {
        use http_body_util::BodyExt;
        Body::Boxed(body.map_err(Into::into).boxed())
    }

    /// Any body of bytes, `Sync` or not. A [`Body`] comes back as itself
    /// with no allocation; anything else is boxed once.
    ///
    /// This is how a response from a tower-http layer, whose body is the
    /// layer's own type, becomes one the server can write.
    ///
    /// ```rust
    /// use toxi_core::Body;
    /// use http_body::Body as _;
    ///
    /// let own = Body::wrap(Body::from("hi"));
    /// assert!(matches!(own, Body::Full(_)));
    ///
    /// let other = Body::wrap(http_body_util::Full::new(bytes::Bytes::from("hi")));
    /// assert_eq!(other.size_hint().exact(), Some(2));
    /// ```
    #[inline]
    pub fn wrap<B>(body: B) -> Self
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        match crate::service::same::<B, Body>(body) {
            std::result::Result::Ok(own) => own,
            std::result::Result::Err(other) => {
                use http_body_util::BodyExt;
                Body::Boxed(
                    SyncBody(std::sync::Mutex::new(Box::pin(other)))
                        .map_err(BodyError::new)
                        .boxed(),
                )
            }
        }
    }

    /// A body that produces nothing and fails.
    ///
    /// For the case where the handler already knows the response cannot be
    /// produced but the status line has gone out.
    pub fn fail(error: impl Into<BodyError>) -> Self {
        Body::Failed(Some(error.into()))
    }

    /// A body fed a chunk at a time from somewhere else.
    ///
    /// The channel is bounded, so a reader that stops reading stops the
    /// producer rather than queueing the whole export in memory.
    ///
    /// ```rust
    /// use toxi_core::{Body, BodyError};
    ///
    /// # async fn example(rows: Vec<std::result::Result<String, std::io::Error>>) -> Body {
    /// let (tx, body) = Body::channel();
    /// tokio::spawn(async move {
    ///     for row in rows {
    ///         match row {
    ///             Ok(row) => { tx.send(format!("data: {row}\n\n")).await.ok(); }
    ///             Err(e) => return tx.abort(BodyError::new(e)).await,
    ///         }
    ///     }
    /// });
    /// # body
    /// # }
    /// ```
    pub fn channel() -> (BodySender, Self) {
        Self::channel_with_depth(CHANNEL_DEPTH)
    }

    /// [`Body::channel`] with a chosen queue depth.
    pub fn channel_with_depth(depth: usize) -> (BodySender, Self) {
        let (tx, rx) = tokio::sync::mpsc::channel(depth.max(1));
        (BodySender(tx), Body::Channel(rx))
    }

    /// A body from a stream of chunks.
    ///
    /// An `Err` item ends the body as a failure, the same way
    /// [`BodySender::abort`] does.
    pub fn from_stream<S, D, E>(stream: S) -> Self
    where
        S: futures_util::Stream<Item = std::result::Result<D, E>> + Send + Sync + 'static,
        D: Into<Bytes>,
        E: Into<BodyError>,
    {
        use futures_util::StreamExt;
        let framed = stream.map(|item| match item {
            std::result::Result::Ok(data) => {
                std::result::Result::Ok(http_body::Frame::data(data.into()))
            }
            std::result::Result::Err(e) => std::result::Result::Err(e.into()),
        });
        Body::new(http_body_util::StreamBody::new(framed))
    }
}

impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Body::Full(Some(bytes))
    }
}

impl From<Vec<u8>> for Body {
    fn from(bytes: Vec<u8>) -> Self {
        Body::Full(Some(Bytes::from(bytes)))
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Body::Full(Some(Bytes::from(text)))
    }
}

impl From<&'static str> for Body {
    fn from(text: &'static str) -> Self {
        Body::Full(Some(Bytes::from_static(text.as_bytes())))
    }
}

impl std::fmt::Debug for Body {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Body::Empty => f.write_str("Body::Empty"),
            Body::Full(b) => write!(f, "Body::Full({} bytes)", b.as_ref().map_or(0, |b| b.len())),
            Body::Incoming(_) => f.write_str("Body::Incoming"),
            Body::Channel(_) => f.write_str("Body::Channel"),
            Body::Failed(_) => f.write_str("Body::Failed"),
            Body::Boxed(_) => f.write_str("Body::Boxed"),
        }
    }
}

impl http_body::Body for Body {
    type Data = Bytes;
    type Error = BodyError;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>>
    {
        use std::task::Poll;
        match self.get_mut() {
            Body::Empty => Poll::Ready(None),
            Body::Full(slot) => match slot.take() {
                Some(bytes) if !bytes.is_empty() => {
                    let frame = http_body::Frame::data(bytes);
                    Poll::Ready(Some(std::result::Result::Ok(frame)))
                }
                _ => Poll::Ready(None),
            },
            Body::Incoming(inner) => std::pin::Pin::new(inner)
                .poll_frame(cx)
                .map(|opt| opt.map(|res| res.map_err(BodyError::from))),
            Body::Channel(rx) => rx.poll_recv(cx).map(|opt| {
                opt.map(|chunk| chunk.map(http_body::Frame::data))
            }),
            Body::Failed(slot) => match slot.take() {
                Some(e) => Poll::Ready(Some(std::result::Result::Err(e))),
                None => Poll::Ready(None),
            },
            Body::Boxed(inner) => std::pin::Pin::new(inner).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Body::Empty => true,
            Body::Full(slot) => slot.as_ref().is_none_or(|b| b.is_empty()),
            Body::Incoming(inner) => inner.is_end_stream(),
            Body::Channel(_) => false,
            Body::Failed(slot) => slot.is_none(),
            Body::Boxed(inner) => inner.is_end_stream(),
        }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        match self {
            Body::Empty => http_body::SizeHint::with_exact(0),
            Body::Full(slot) => {
                http_body::SizeHint::with_exact(slot.as_ref().map_or(0, |b| b.len()) as u64)
            }
            Body::Incoming(inner) => inner.size_hint(),
            Body::Channel(_) => http_body::SizeHint::default(),
            Body::Failed(_) => http_body::SizeHint::default(),
            Body::Boxed(inner) => inner.size_hint(),
        }
    }
}

/// Makes a body that is only `Send` usable where `Sync` is asked for. The
/// lock is only taken for `size_hint` and `is_end_stream`; polling goes
/// through `&mut` and never touches it.
struct SyncBody<B>(std::sync::Mutex<std::pin::Pin<Box<B>>>);

impl<B: http_body::Body> http_body::Body for SyncBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<B::Data>, B::Error>>> {
        let inner = self.get_mut().0.get_mut().unwrap_or_else(|p| p.into_inner());
        inner.as_mut().poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0.lock().map(|b| b.is_end_stream()).unwrap_or(false)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0.lock().map(|b| b.size_hint()).unwrap_or_default()
    }
}
