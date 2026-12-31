//! HTTP/3 bodies as streams: the request body reaches the handler as it
//! arrives, and the response goes out frame by frame.

use bytes::{Buf, Bytes};
use h3::server::RequestStream;
use http_body_util::BodyExt;

use super::http3_server::wrap;
use crate::error::Result;
use crate::types::{Body, BodyError};

type Recv = RequestStream<h3_quinn::RecvStream, Bytes>;
type Send = RequestStream<h3_quinn::SendStream<Bytes>, Bytes>;

/// Chunks in flight between the stream and a handler that is behind.
const DEPTH: usize = 4;

/// The request body, read off the stream by a task as the handler pulls.
pub(super) fn incoming(mut recv: Recv, max_body: usize) -> Body {
    let (tx, body) = Body::channel_with_depth(DEPTH);
    tokio::spawn(async move {
        let mut seen = 0usize;
        loop {
            match recv.recv_data().await {
                Ok(Some(mut chunk)) => {
                    seen += chunk.remaining();
                    // the handler dropped the body: stop reading
                    if tx.send(chunk.copy_to_bytes(chunk.remaining())).await.is_err() {
                        return;
                    }
                    // the chunk that crossed the limit went through, so an
                    // extractor counting the body answers 413; nothing more
                    // is read
                    if seen > max_body {
                        return;
                    }
                }
                Ok(None) => return,
                Err(e) => {
                    tx.abort(BodyError::new(e.to_string())).await;
                    return;
                }
            }
        }
    });
    body
}

/// Write a response body frame by frame, trailers last.
pub(super) async fn outgoing(send: &mut Send, mut body: Body) -> Result<()> {
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(wrap)?;
        match frame.into_data() {
            Ok(data) => {
                if !data.is_empty() {
                    send.send_data(data).await.map_err(wrap)?;
                }
            }
            Err(frame) => {
                if let Ok(trailers) = frame.into_trailers() {
                    send.send_trailers(trailers).await.map_err(wrap)?;
                }
            }
        }
    }
    Ok(())
}
