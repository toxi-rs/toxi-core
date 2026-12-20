//! Multipart is a parser on the request path, so it gets the same
//! treatment as the HTTP/1.1 codec: the interesting inputs are the ones
//! nobody meant to send.
#![cfg(feature = "multipart")]

use toxi_core::extract::BodyLimit;
use toxi_core::multipart::{Limits, Multipart};
use toxi_core::types::{Body, ToxiRequest};

const B: &str = "----toxiboundary";

fn request(body: Vec<u8>, content_type: &str) -> ToxiRequest {
    http::Request::builder()
        .method("POST")
        .uri("/upload")
        .header(http::header::CONTENT_TYPE, content_type)
        .body(Body::from(bytes::Bytes::from(body)))
        .unwrap()
}

fn multipart(body: Vec<u8>) -> ToxiRequest {
    request(body, &format!("multipart/form-data; boundary={B}"))
}

/// Build a well-formed body out of (name, filename, content) parts.
fn form(parts: &[(&str, Option<&str>, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, filename, content) in parts {
        out.extend_from_slice(format!("--{B}\r\n").as_bytes());
        match filename {
            Some(filename) => out.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\n\
                     Content-Type: application/octet-stream\r\n\r\n"
                )
                .as_bytes(),
            ),
            None => out.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
            ),
        }
        out.extend_from_slice(content);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(format!("--{B}--\r\n").as_bytes());
    out
}

fn tmp(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("toxi-mp-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn an_ordinary_form_reads_field_by_field() {
    let body = form(&[
        ("caption", None, b"a day at the beach"),
        ("file", Some("photo.jpg"), b"\xff\xd8\xff\xe0 not really a jpeg"),
    ]);
    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();

    let first = form.next_field().await.unwrap().expect("a first field");
    assert_eq!(first.name(), Some("caption"));
    assert_eq!(first.file_name(), None);
    assert_eq!(first.text().await.unwrap(), "a day at the beach");

    let second = form.next_field().await.unwrap().expect("a second field");
    assert_eq!(second.name(), Some("file"));
    assert_eq!(second.file_name(), Some("photo.jpg"));
    assert_eq!(second.content_type(), Some("application/octet-stream"));
    assert_eq!(second.bytes().await.unwrap().len(), 22);

    assert!(form.next_field().await.unwrap().is_none());
    assert_eq!(form.fields_read(), 2);
}

/// A file goes to disk a chunk at a time. Nothing holds it whole.
#[tokio::test]
async fn a_file_streams_to_disk() {
    let payload = vec![b'z'; 3 * 1024 * 1024];
    let body = form(&[("file", Some("big.bin"), &payload)]);
    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();

    let dir = tmp("stream");
    let field = form.next_field().await.unwrap().unwrap();
    let written = field.save_in(&dir).await.unwrap();

    assert_eq!(written, dir.join("big.bin"));
    assert_eq!(std::fs::metadata(&written).unwrap().len() as usize, payload.len());
    std::fs::remove_dir_all(&dir).ok();
}

/// `chunk` is the streaming path, and it must hand over the real bytes in
/// order without ever collecting them.
#[tokio::test]
async fn chunks_arrive_in_order_and_add_up() {
    let payload: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    let body = form(&[("file", Some("x.bin"), &payload)]);
    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();

    let mut field = form.next_field().await.unwrap().unwrap();
    let mut seen = Vec::new();
    while let Some(chunk) = field.chunk().await.unwrap() {
        seen.extend_from_slice(&chunk);
    }
    assert_eq!(seen, payload);
    assert_eq!(field.bytes_read(), payload.len() as u64);
}

/// The classic one. A filename may not choose a directory, and this has to
/// hold without the application remembering to sanitise anything.
#[tokio::test]
async fn a_traversing_filename_cannot_escape_the_directory() {
    let root = tmp("escape");
    // Uploads land one level down, so "outside.txt" at the root is only
    // reachable by escaping.
    let dir = root.join("uploads");
    std::fs::create_dir_all(&dir).unwrap();
    let outside = root.join("outside.txt");

    for hostile in [
        "../outside.txt",
        "../../outside.txt",
        "..\\..\\outside.txt",
        "/tmp/outside.txt",
        "sub/../../outside.txt",
    ] {
        let body = form(&[("file", Some(hostile), b"owned")]);
        let mut req = multipart(body);
        let mut form = Multipart::from_body(&mut req).unwrap();
        let field = form.next_field().await.unwrap().unwrap();

        let written = field.save_in(&dir).await.expect("should still write");
        assert_eq!(
            written.parent(),
            Some(dir.as_path()),
            "{hostile} was written to {written:?}"
        );
        assert!(
            !outside.exists(),
            "{hostile} escaped and wrote {outside:?}"
        );
    }
    std::fs::remove_dir_all(&root).ok();
}

/// A filename that reduces to nothing is refused rather than guessed at,
/// and nothing is left on disk.
#[tokio::test]
async fn a_filename_with_nothing_left_is_refused() {
    let dir = tmp("nofilename");
    let body = form(&[("file", Some("../.."), b"x")]);
    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();
    let field = form.next_field().await.unwrap().unwrap();

    assert!(field.save_in(&dir).await.is_err());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    std::fs::remove_dir_all(&dir).ok();
}

/// A body that stops before its closing boundary is truncated, and a
/// truncated upload must not read as a complete one.
#[tokio::test]
async fn a_missing_final_boundary_is_an_error() {
    let mut body = form(&[("file", Some("a.txt"), b"hello")]);
    let cut = body.len() - format!("--{B}--\r\n").len();
    body.truncate(cut);

    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();
    let field = form.next_field().await.unwrap().unwrap();
    let outcome = field.bytes().await;
    assert!(
        outcome.is_err(),
        "a truncated body read as complete: {:?}",
        outcome.map(|b| b.len())
    );
}

#[tokio::test]
async fn a_body_that_is_not_multipart_is_refused() {
    let mut req = request(b"{\"not\":\"a form\"}".to_vec(), "application/json");
    let err = match Multipart::from_body(&mut req) {
        Err(e) => e,
        Ok(_) => panic!("a JSON body was accepted as multipart"),
    };
    assert_eq!(err.status_code(), http::StatusCode::BAD_REQUEST);

    let mut req = http::Request::builder()
        .uri("/upload")
        .body(Body::from(bytes::Bytes::from_static(b"x")))
        .unwrap();
    assert!(Multipart::from_body(&mut req).is_err());
}

#[tokio::test]
async fn a_boundary_that_never_appears_yields_nothing() {
    let mut req = multipart(b"there is no boundary in here at all".to_vec());
    let mut form = Multipart::from_body(&mut req).unwrap();
    // Either no field or an error, never a field full of the raw body.
    match form.next_field().await {
        Ok(None) => {}
        Ok(Some(field)) => panic!("invented a field named {:?}", field.name()),
        Err(_) => {}
    }
}

/// A hundred thousand empty parts is cheap to send. It must not be
/// expensive to parse.
#[tokio::test]
async fn the_field_count_is_capped() {
    let mut body = Vec::new();
    for i in 0..50 {
        body.extend_from_slice(format!("--{B}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"f{i}\"\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{B}--\r\n").as_bytes());

    let mut req = multipart(body);
    let mut form = Multipart::from_body_with(
        &mut req,
        Limits {
            max_fields: 10,
            ..Limits::default()
        },
    )
    .unwrap();

    let mut read = 0;
    let err = loop {
        match form.next_field().await {
            Ok(Some(_)) => read += 1,
            Ok(None) => panic!("the cap was never reached, {read} fields read"),
            Err(e) => break e,
        }
    };
    assert_eq!(read, 10);
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_field_larger_than_its_limit_is_refused() {
    let body = form(&[("caption", None, &vec![b'x'; 5000])]);
    let mut req = multipart(body);
    let mut form = Multipart::from_body_with(
        &mut req,
        Limits {
            max_field_size: 1000,
            ..Limits::default()
        },
    )
    .unwrap();
    let field = form.next_field().await.unwrap().unwrap();
    let err = field.text().await.unwrap_err();
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_file_larger_than_its_limit_leaves_nothing_behind() {
    let dir = tmp("toobig");
    let body = form(&[("file", Some("big.bin"), &vec![b'x'; 20_000])]);
    let mut req = multipart(body);
    let mut form = Multipart::from_body_with(
        &mut req,
        Limits {
            max_file_size: 4096,
            ..Limits::default()
        },
    )
    .unwrap();
    let field = form.next_field().await.unwrap().unwrap();
    let err = field.save_in(&dir).await.unwrap_err();
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        0,
        "a refused upload left a partial file behind"
    );
    std::fs::remove_dir_all(&dir).ok();
}

/// The server's own body limit is the one the application configured, and
/// it has to hold for a streamed upload too.
#[tokio::test]
async fn the_servers_body_limit_still_applies() {
    let body = form(&[("file", Some("big.bin"), &vec![b'x'; 200_000])]);
    let mut req = multipart(body);
    req.extensions_mut().insert(BodyLimit(50_000));

    let mut form = Multipart::from_body(&mut req).unwrap();
    // The limit may be hit while looking for the first field or while
    // reading it, depending on how the body is framed. Either is the
    // right answer; carrying on is not.
    let err = match form.next_field().await {
        Err(e) => e,
        Ok(None) => panic!("an over-limit body read as empty"),
        Ok(Some(mut field)) => {
            let mut found = None;
            while found.is_none() {
                match field.chunk().await {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(e) => found = Some(e),
                }
            }
            found.expect("the body limit was not enforced on a streamed upload")
        }
    };
    assert_eq!(err.status_code(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

/// A part with no Content-Disposition has no name. That is a fact about
/// the request, not a reason to fall over.
#[tokio::test]
async fn a_part_without_a_disposition_has_no_name() {
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{B}\r\n").as_bytes());
    body.extend_from_slice(b"Content-Type: text/plain\r\n\r\n");
    body.extend_from_slice(b"anonymous");
    body.extend_from_slice(format!("\r\n--{B}--\r\n").as_bytes());

    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();
    match form.next_field().await {
        Ok(Some(field)) => {
            assert_eq!(field.name(), None);
            assert_eq!(field.file_name(), None);
        }
        Ok(None) => {}
        Err(e) => assert_eq!(e.status_code(), http::StatusCode::BAD_REQUEST),
    }
}

/// Bare LF instead of CRLF, which is the oldest framing trick there is.
#[tokio::test]
async fn bare_lf_line_endings_do_not_smuggle_a_part() {
    let body = format!(
        "--{B}\nContent-Disposition: form-data; name=\"a\"\n\nvalue\n--{B}--\n"
    )
    .into_bytes();
    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();

    match form.next_field().await {
        Ok(Some(field)) => {
            // If it is parsed at all, it must not be parsed into something
            // the sender did not write.
            let name = field.name().map(|s| s.to_string());
            let text = field.text().await.unwrap_or_default();
            assert!(
                name.is_none() || !text.contains(B),
                "a boundary survived inside a field value"
            );
        }
        Ok(None) => {}
        Err(e) => assert_eq!(e.status_code(), http::StatusCode::BAD_REQUEST),
    }
}

/// Two Content-Disposition headers on one part. Whatever is picked, it
/// must be one of them and not a blend.
#[tokio::test]
async fn a_duplicated_disposition_does_not_blend() {
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{B}\r\n").as_bytes());
    body.extend_from_slice(b"Content-Disposition: form-data; name=\"first\"\r\n");
    body.extend_from_slice(
        b"Content-Disposition: form-data; name=\"second\"; filename=\"../escape\"\r\n\r\n",
    );
    body.extend_from_slice(b"value");
    body.extend_from_slice(format!("\r\n--{B}--\r\n").as_bytes());

    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();
    match form.next_field().await {
        Ok(Some(field)) => {
            if let Some(name) = field.name() {
                assert!(name == "first" || name == "second", "invented name {name}");
            }
            if let Some(safe) = field.safe_file_name() {
                assert!(!safe.contains(".."), "a traversal survived as {safe}");
            }
        }
        Ok(None) => {}
        Err(e) => assert_eq!(e.status_code(), http::StatusCode::BAD_REQUEST),
    }
}

/// An absurd header count on one part must not be answered with an
/// unbounded parse.
#[tokio::test]
async fn an_absurd_header_count_is_refused_not_absorbed() {
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{B}\r\n").as_bytes());
    body.extend_from_slice(b"Content-Disposition: form-data; name=\"a\"\r\n");
    for i in 0..5000 {
        body.extend_from_slice(format!("X-Pad-{i}: {i}\r\n").as_bytes());
    }
    body.extend_from_slice(b"\r\nvalue");
    body.extend_from_slice(format!("\r\n--{B}--\r\n").as_bytes());

    let mut req = multipart(body);
    let mut form = Multipart::from_body(&mut req).unwrap();
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        form.next_field(),
    )
    .await
    .expect("parsing 5000 part headers did not finish");

    match outcome {
        Ok(Some(field)) => assert_eq!(field.name(), Some("a")),
        Ok(None) => {}
        Err(e) => assert_eq!(e.status_code(), http::StatusCode::BAD_REQUEST),
    }
}

/// A boundary the client made up in a hostile shape. None of these may
/// panic or hang.
#[tokio::test]
async fn hostile_boundaries_do_not_panic() {
    for content_type in [
        "multipart/form-data",
        "multipart/form-data; boundary=",
        "multipart/form-data; boundary=\"\"",
        "multipart/form-data; boundary=--",
        &format!("multipart/form-data; boundary={}", "a".repeat(5000)),
        "multipart/form-data; boundary=a; boundary=b",
        "multipart/form-data; boundary=a\tb",
        "multipart/form-data; boundary=; charset=utf-8",
    ] {
        let mut req = request(form(&[("a", None, b"1")]), content_type);
        match Multipart::from_body(&mut req) {
            Err(e) => assert_eq!(e.status_code(), http::StatusCode::BAD_REQUEST),
            Ok(mut form) => {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    form.next_field(),
                )
                .await
                .unwrap_or_else(|_| panic!("{content_type} hung the parser"));
            }
        }
    }
}
