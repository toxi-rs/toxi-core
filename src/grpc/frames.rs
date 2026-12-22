//! Many messages on one body.
//!
//! Unary gRPC is one length-prefixed message and done, so the framing in
//! `mod.rs` can work on the collected bytes. A stream cannot: the messages
//! arrive over however many HTTP/2 DATA frames the peer felt like sending,
//! a message can straddle two of them and two messages can share one.

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes, BytesMut};
use futures_util::Stream;
use http::HeaderMap;
use http_body_util::BodyExt;

use super::MAX_MESSAGE;
use crate::error::{Error, Result};

/// Reassembles messages out of however the transport chopped the body up.
pub(crate) struct FrameDecoder {
    buf: BytesMut,
}

impl FrameDecoder {
    pub(crate) fn new() -> Self {
        Self {
            buf: BytesMut::new(),
        }
    }

    pub(crate) fn push(&mut self, chunk: Bytes) {
        self.buf.extend_from_slice(&chunk);
    }

    /// Bytes held that are not yet a whole message.
    pub(crate) fn pending(&self) -> usize {
        self.buf.len()
    }

    /// The next whole message, or `None` while the header or the payload is
    /// still short.
    pub(crate) fn next<T: prost::Message + Default>(&mut self) -> Result<Option<T>> {
        if self.buf.len() < 5 {
            return Ok(None);
        }
        if self.buf[0] != 0 {
            return Err(Error::BadRequest(
                "grpc: compressed frame, no encoding negotiated".into(),
            ));
        }
        let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
        if len > MAX_MESSAGE {
            return Err(Error::BadRequest(format!(
                "grpc: message of {len} bytes over limit"
            )));
        }
        if self.buf.len() < 5 + len {
            return Ok(None);
        }
        self.buf.advance(5);
        let payload = self.buf.split_to(len).freeze();
        T::decode(payload)
            .map(Some)
            .map_err(|e| Error::BadRequest(format!("grpc: decode: {e}")))
    }
}

/// A sequence of gRPC messages.
///
/// What a streaming handler reads its requests from and what a streaming
/// call hands back. On the client side the stream ends in an error when the
/// trailers carried a non-OK `grpc-status`, so a failure halfway through a
/// stream is not mistaken for a short but complete one.
pub struct GrpcStream<T> {
    inner: Pin<Box<dyn Stream<Item = Result<T>> + Send>>,
}

impl<T> GrpcStream<T> {
    pub(crate) fn new(inner: impl Stream<Item = Result<T>> + Send + 'static) -> Self {
        Self {
            inner: Box::pin(inner),
        }
    }

    /// Everything the stream produces, or the first error.
    pub async fn collect_all(mut self) -> Result<Vec<T>> {
        use futures_util::StreamExt;
        let mut out = Vec::new();
        while let Some(item) = self.inner.next().await {
            out.push(item?);
        }
        Ok(out)
    }

    /// The next message.
    pub async fn next(&mut self) -> Option<Result<T>> {
        use futures_util::StreamExt;
        self.inner.next().await
    }
}

impl<T> Stream for GrpcStream<T> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// Decode every message in a body.
///
/// `check_status` is for the client half: the outcome of a streaming call
/// is in the trailers, and a stream that ends without them ended because
/// the connection did.
pub(crate) fn message_stream<T, B>(body: B, check_status: bool) -> impl Stream<Item = Result<T>> + Send
where
    T: prost::Message + Default + Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send,
{
    struct State<B> {
        body: Option<B>,
        decoder: FrameDecoder,
        trailers: Option<HeaderMap>,
    }

    let state = State {
        body: Some(body),
        decoder: FrameDecoder::new(),
        trailers: None,
    };

    futures_util::stream::unfold(state, move |mut state: State<B>| async move {
        loop {
            match state.decoder.next::<T>() {
                Ok(Some(msg)) => return Some((Ok(msg), state)),
                Ok(None) => {}
                Err(e) => {
                    state.body = None;
                    return Some((Err(e), state));
                }
            }

            let Some(body) = state.body.as_mut() else {
                return None;
            };

            match body.frame().await {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => state.decoder.push(data),
                    Err(frame) => {
                        if let Ok(trailers) = frame.into_trailers() {
                            state.trailers = Some(trailers);
                        }
                    }
                },
                Some(Err(e)) => {
                    state.body = None;
                    return Some((
                        Err(Error::ServiceUnavailable(format!("grpc: body: {e}"))),
                        state,
                    ));
                }
                None => {
                    state.body = None;
                    if state.decoder.pending() != 0 {
                        return Some((
                            Err(Error::ServiceUnavailable(
                                "grpc: body ended mid message".into(),
                            )),
                            state,
                        ));
                    }
                    if check_status {
                        if let Some(err) = end_of_call(state.trailers.as_ref()) {
                            return Some((Err(err), state));
                        }
                    }
                    return None;
                }
            }
        }
    })
}

/// What the trailers at the end of a streaming call mean.
fn end_of_call(trailers: Option<&HeaderMap>) -> Option<Error> {
    let Some(trailers) = trailers else {
        return Some(Error::ServiceUnavailable(
            "grpc: stream ended with no status".into(),
        ));
    };
    match super::client::read_status(trailers) {
        Some(status) if status.code != super::code::OK => Some(status.into()),
        Some(_) => None,
        None => Some(Error::ServiceUnavailable(
            "grpc: stream ended with no status".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc::encode_frame;

    #[derive(Clone, PartialEq, prost::Message)]
    struct N {
        #[prost(int32, tag = "1")]
        n: i32,
    }

    #[test]
    fn a_message_split_across_chunks_is_put_back_together() {
        let framed = encode_frame(&N { n: 4242 });
        let mut dec = FrameDecoder::new();
        for byte in framed.iter() {
            assert!(dec.next::<N>().unwrap().is_none());
            dec.push(Bytes::from(vec![*byte]));
        }
        assert_eq!(dec.next::<N>().unwrap().unwrap().n, 4242);
        assert_eq!(dec.pending(), 0);
    }

    #[test]
    fn two_messages_in_one_chunk_come_out_separately() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&encode_frame(&N { n: 1 }));
        buf.extend_from_slice(&encode_frame(&N { n: 2 }));
        buf.extend_from_slice(&encode_frame(&N { n: 3 }));

        let mut dec = FrameDecoder::new();
        dec.push(buf.freeze());
        assert_eq!(dec.next::<N>().unwrap().unwrap().n, 1);
        assert_eq!(dec.next::<N>().unwrap().unwrap().n, 2);
        assert_eq!(dec.next::<N>().unwrap().unwrap().n, 3);
        assert!(dec.next::<N>().unwrap().is_none());
    }

    #[test]
    fn an_oversized_length_is_refused_before_anything_is_allocated() {
        let mut dec = FrameDecoder::new();
        dec.push(Bytes::from_static(&[0, 0xff, 0xff, 0xff, 0xff]));
        assert!(dec.next::<N>().is_err());
    }
}
