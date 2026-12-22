//! Streaming calls.
//!
//! The unary path collects the body and reads the trailers at the end. A
//! stream cannot wait for the end, so the messages come out as they arrive
//! and the status arrives last, as the final item if it is not OK.

use std::marker::PhantomData;
use std::time::{Duration, Instant};

use futures_util::{Stream, StreamExt};
use http::HeaderMap;

use super::GrpcClient;
use crate::error::{Error, Result};
use crate::grpc::frames::{message_stream, GrpcStream};
use crate::grpc::{code, encode_frame};
use crate::types::{Body, BodySender};

/// The sending half of a streaming call.
///
/// Dropping it ends the request stream, which is how the callee learns the
/// caller has said everything it is going to say.
pub struct GrpcSink<Req> {
    tx: BodySender,
    _msg: PhantomData<fn(Req)>,
}

impl<Req: prost::Message> GrpcSink<Req> {
    pub(crate) fn new(tx: BodySender) -> Self {
        Self {
            tx,
            _msg: PhantomData,
        }
    }

    /// Send one message, waiting if the callee is behind.
    pub async fn send(&self, msg: &Req) -> Result<()> {
        self.tx
            .send(encode_frame(msg))
            .await
            .map_err(|_| Error::ServiceUnavailable("grpc client: callee stopped reading".into()))
    }

    /// End the request stream without dropping the handle.
    pub fn finish(self) {}

    /// Whether the callee is still reading.
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

impl GrpcClient {
    /// One request message, a stream of replies.
    pub async fn server_stream<Req, Res>(&self, path: &str, msg: &Req) -> Result<GrpcStream<Res>>
    where
        Req: prost::Message,
        Res: prost::Message + Default + Send + 'static,
    {
        self.server_stream_with(path, msg, &HeaderMap::new()).await
    }

    /// The same, with metadata.
    pub async fn server_stream_with<Req, Res>(
        &self,
        path: &str,
        msg: &Req,
        metadata: &HeaderMap,
    ) -> Result<GrpcStream<Res>>
    where
        Req: prost::Message,
        Res: prost::Message + Default + Send + 'static,
    {
        self.open(path, Body::Full(Some(encode_frame(msg))), metadata)
            .await
    }

    /// A stream each way.
    ///
    /// The sink and the stream are independent: nothing here makes the
    /// caller finish sending before it starts reading, which is the point
    /// of a bidirectional call. For a client-streaming method, send
    /// everything, drop the sink and read the one reply.
    pub async fn bidi<Req, Res>(&self, path: &str) -> Result<(GrpcSink<Req>, GrpcStream<Res>)>
    where
        Req: prost::Message,
        Res: prost::Message + Default + Send + 'static,
    {
        self.bidi_with(path, &HeaderMap::new()).await
    }

    /// The same, with metadata.
    pub async fn bidi_with<Req, Res>(
        &self,
        path: &str,
        metadata: &HeaderMap,
    ) -> Result<(GrpcSink<Req>, GrpcStream<Res>)>
    where
        Req: prost::Message,
        Res: prost::Message + Default + Send + 'static,
    {
        let (tx, body) = Body::channel();
        let replies = self.open(path, body, metadata).await?;
        Ok((GrpcSink::new(tx), replies))
    }

    /// Send the request and hand back the replies as they arrive.
    ///
    /// The response is not waited for here. A client-streaming callee only
    /// answers once it has read everything, and a caller that cannot send
    /// until the answer arrives would wait for itself.
    async fn open<Res>(
        &self,
        path: &str,
        body: Body,
        metadata: &HeaderMap,
    ) -> Result<GrpcStream<Res>>
    where
        Res: prost::Message + Default + Send + 'static,
    {
        let deadline = self.stream_deadline(metadata);
        let request = self.build_request(path, body, metadata, deadline)?;
        let authority = self.authority().to_string();
        let path = path.to_string();

        let mut sender = self.sender().await?;
        // Getting onto the connection is bounded even when the stream is
        // not: a peer that never opens a window is a hang, not a long call.
        match tokio::time::timeout(self.timeout, sender.ready()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                return Err(Error::ServiceUnavailable(format!(
                    "grpc client: {authority} not ready: {e}"
                )))
            }
            Err(_) => {
                return Err(Error::ServiceUnavailable(format!(
                    "grpc client: {authority} did not accept {path} in {:?}",
                    self.timeout
                )))
            }
        }

        let pending = sender.send_request(request);
        let messages = replies::<Res, _>(pending, authority, path);
        Ok(match deadline {
            Some(d) => GrpcStream::new(bounded(messages, Instant::now() + d)),
            None => GrpcStream::new(messages),
        })
    }

    /// A streaming call runs to the shorter of the caller's deadline and
    /// this client's own, and to neither when there is neither.
    fn stream_deadline(&self, metadata: &HeaderMap) -> Option<Duration> {
        let inherited = metadata
            .get("grpc-timeout")
            .and_then(|v| v.to_str().ok())
            .and_then(crate::deadline::parse_timeout);
        match (inherited, self.stream_timeout) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, b) => b,
        }
    }
}

/// The response head, then every message in its body.
fn replies<Res, F>(
    pending: F,
    authority: String,
    path: String,
) -> impl Stream<Item = Result<Res>> + Send
where
    Res: prost::Message + Default + Send + 'static,
    F: Response + Send + 'static,
{
    enum Phase<F, S> {
        Starting(F),
        Running(std::pin::Pin<Box<S>>),
        Done,
    }

    futures_util::stream::unfold(Phase::Starting(pending), move |mut phase| {
        let authority = authority.clone();
        let path = path.clone();
        async move {
            loop {
                match phase {
                    Phase::Starting(pending) => match head(pending, &authority, &path).await {
                        Ok(body) => {
                            phase = Phase::Running(Box::pin(message_stream::<Res, _>(body, true)))
                        }
                        Err(e) => return Some((Err(e), Phase::Done)),
                    },
                    Phase::Running(mut stream) => {
                        return match stream.next().await {
                            Some(item) => Some((item, Phase::Running(stream))),
                            None => None,
                        }
                    }
                    Phase::Done => return None,
                }
            }
        }
    })
}

/// Wait for the response head and check it is a gRPC reply at all.
/// Whatever hyper's `send_request` hands back. The type is not nameable.
trait Response:
    std::future::Future<
        Output = std::result::Result<http::Response<hyper::body::Incoming>, hyper::Error>,
    >
{
}

impl<F> Response for F where
    F: std::future::Future<
        Output = std::result::Result<http::Response<hyper::body::Incoming>, hyper::Error>,
    >
{
}

async fn head(
    pending: impl Response,
    authority: &str,
    path: &str,
) -> Result<hyper::body::Incoming> {
    let response = pending
        .await
        .map_err(|e| Error::ServiceUnavailable(format!("grpc client: {authority} {path}: {e}")))?;

    let (parts, body) = response.into_parts();
    if parts.status != http::StatusCode::OK {
        return Err(Error::ServiceUnavailable(format!(
            "grpc client: {authority} {path} answered HTTP {}",
            parts.status
        )));
    }
    // A trailers-only reply: the call failed before a message existed.
    if let Some(status) = super::read_status(&parts.headers) {
        if status.code != code::OK {
            return Err(status.into());
        }
    }
    Ok(body)
}

/// Stop a stream once the deadline passes rather than waiting on a peer
/// that has stopped sending.
fn bounded<T>(
    stream: impl Stream<Item = Result<T>> + Send + 'static,
    at: Instant,
) -> impl Stream<Item = Result<T>> + Send {
    futures_util::stream::unfold(Some(Box::pin(stream)), move |state| async move {
        let mut stream = state?;
        match tokio::time::timeout_at(at.into(), stream.next()).await {
            Ok(Some(item)) => Some((item, Some(stream))),
            Ok(None) => None,
            Err(_) => Some((
                Err(Error::ServiceUnavailable(
                    "grpc client: stream ran past its deadline".into(),
                )),
                None,
            )),
        }
    })
}
