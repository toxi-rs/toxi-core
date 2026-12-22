//! Body reading, which is the part of extraction with edges.

use super::*;
use bytes::Bytes;

/// A body that arrives in several frames, which is what hyper hands over
/// for a chunked upload. The codec path always produces one frame, so
/// without this the multi-frame branch is never exercised.
fn in_frames(chunks: &[&'static [u8]]) -> ToxiRequest {
    use http_body_util::{BodyExt, StreamBody};
    use http_body::Frame;

    let frames: Vec<std::result::Result<Frame<Bytes>, crate::types::BodyError>> = chunks
        .iter()
        .map(|c| Ok(Frame::data(Bytes::from_static(c))))
        .collect();
    let stream = StreamBody::new(futures_util::stream::iter(frames));
    http::Request::new(crate::types::Body::Boxed(stream.boxed()))
}

#[tokio::test]
async fn one_frame_comes_back_whole() {
    let mut req = in_frames(&[b"hello world"]);
    assert_eq!(&read_body(&mut req).await.unwrap()[..], b"hello world");
}

#[tokio::test]
async fn several_frames_are_joined_in_order() {
    let mut req = in_frames(&[b"hel", b"lo ", b"world"]);
    assert_eq!(&read_body(&mut req).await.unwrap()[..], b"hello world");
}

#[tokio::test]
async fn an_empty_body_is_empty_not_an_error() {
    let mut req = in_frames(&[]);
    assert!(read_body(&mut req).await.unwrap().is_empty());
}

#[tokio::test]
async fn the_limit_counts_every_frame_not_just_the_last() {
    let mut req = in_frames(&[b"aaaa", b"bbbb", b"cccc"]);
    req.extensions_mut().insert(BodyLimit(8));
    assert!(matches!(
        read_body(&mut req).await,
        Err(Error::PayloadTooLarge(_))
    ));
}

#[tokio::test]
async fn a_body_inside_the_limit_is_served() {
    let mut req = in_frames(&[b"aaaa", b"bbbb"]);
    req.extensions_mut().insert(BodyLimit(8));
    assert_eq!(&read_body(&mut req).await.unwrap()[..], b"aaaabbbb");
}
