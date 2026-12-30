//! The future a `Router` returns as a tower `Service`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::EndpointFuture;
use crate::error::Result;
use crate::types::{Body, ToxiResponse};

/// What [`Router`](super::Router) returns from `Service::call`: the matched
/// handler's own future, or the answer to a miss. Nothing is allocated for
/// it beyond what the handler allocates.
pub struct RouterFuture(pub(super) Routed);

pub(super) enum Routed {
    Call(EndpointFuture),
    Answer(Option<Result<ToxiResponse>>),
}

impl Future for RouterFuture {
    type Output = Result<http::Response<Body>>;

    // polled from the server's generic loop in another crate
    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.0 {
            Routed::Call(future) => future.as_mut().poll(cx).map(|r| r.map(ToxiResponse::into_inner)),
            Routed::Answer(answer) => {
                Poll::Ready(answer.take().expect("polled after completion").map(ToxiResponse::into_inner))
            }
        }
    }
}

impl std::fmt::Debug for RouterFuture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RouterFuture")
    }
}
