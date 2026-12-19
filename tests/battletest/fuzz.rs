//! Bounded in-process fuzzing of the request parser and the chunked
//! decoder, driven over a real socket so no internals have to be exported.
//!
//! Time budget comes from BATTLETEST_FUZZ_SECS (default 15 per target) and
//! the seed from BATTLETEST_FUZZ_SEED, so a failure is replayable. Any
//! failing input is written next to the harness as a pastable reproducer.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::common::{serve_with, Conn};

/// xorshift64*, so a seed replays exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
    fn byte(&mut self) -> u8 {
        (self.next() & 0xff) as u8
    }
}

fn budget(default: u64) -> Duration {
    let secs = std::env::var("BATTLETEST_FUZZ_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default);
    Duration::from_secs(secs)
}

fn seed() -> u64 {
    std::env::var("BATTLETEST_FUZZ_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x5eed_1234_abcd_0001)
}

fn save(name: &str, input: &[u8]) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("battletest/out");
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join(name);
    let _ = std::fs::write(&path, input);
    path.display().to_string()
}

/// Send one case on its own connection and collect what comes back.
async fn probe(addr: std::net::SocketAddr, input: &[u8]) -> Result<Vec<u8>, String> {
    let mut socket = match tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return Err(format!("connect failed: {e}")),
        Err(_) => return Err("connect timed out: the server stopped accepting".into()),
    };
    let _ = socket.set_nodelay(true);
    if socket.write_all(input).await.is_err() {
        // A refusal that closes before we finish writing is fine.
    }
    // Half close, so an incomplete head is not held for the head timeout.
    let _ = socket.shutdown().await;

    let mut out = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err("server never finished answering".into());
        }
        let mut chunk = [0u8; 8192];
        match tokio::time::timeout(left, socket.read(&mut chunk)).await {
            Err(_) => return Err("server never finished answering".into()),
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => out.extend_from_slice(&chunk[..n]),
            Ok(Err(_)) => break,
        }
        if out.len() > 4 * 1024 * 1024 {
            return Err("server sent an absurd amount of data".into());
        }
    }
    Ok(out)
}

/// Every byte the server emits must be a well formed HTTP/1.1 response.
fn check_shape(out: &[u8]) -> Result<(), String> {
    if out.is_empty() {
        return Ok(());
    }
    if !out.starts_with(b"HTTP/1.1 ") {
        return Err(format!(
            "response does not start with a status line: {:?}",
            String::from_utf8_lossy(&out[..out.len().min(80)])
        ));
    }
    let Some(end) = super::common::find(out, b"\r\n\r\n") else {
        return Err("response head is never terminated".into());
    };
    let head = String::from_utf8_lossy(&out[..end]).to_string();
    for line in head.split("\r\n").skip(1) {
        if line.is_empty() {
            return Err(format!("empty header line inside the head: {head:?}"));
        }
        if !line.contains(':') {
            return Err(format!("header line without a colon: {line:?}"));
        }
    }
    if head.split("\r\n").count() != head.lines().count() {
        return Err(format!("a bare LF got into the head: {head:?}"));
    }
    Ok(())
}

async fn canary(addr: std::net::SocketAddr) -> Result<(), String> {
    let mut conn = Conn::open(addr).await;
    conn.send(b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await;
    match conn.read_one(Duration::from_secs(3)).await {
        Ok(resp) if resp.status == 200 => Ok(()),
        Ok(resp) => Err(format!("canary got {} instead of 200", resp.status)),
        Err(e) => Err(format!("canary failed: {e}")),
    }
}

const SEEDS: &[&str] = &[
    "GET /hello HTTP/1.1\r\nHost: x\r\n\r\n",
    "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello",
    "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
    "HEAD /blob?id=1&size=10 HTTP/1.1\r\nHost: x\r\n\r\n",
    "OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n",
    "GET http://x/hello HTTP/1.1\r\nHost: x\r\n\r\n",
    "GET /hello HTTP/1.0\r\n\r\n",
    "POST /echo HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\nhi",
    "TRACE / HTTP/1.1\r\nHost: x\r\n\r\n",
    "GET /hello HTTP/1.1\r\nHost: x\r\n\r\nGET /hello HTTP/1.1\r\nHost: x\r\n\r\n",
];

/// Interesting bytes for a protocol that is framed on CR, LF, colon and
/// space.
const SPICE: &[u8] = b"\r\n:; ,\t0%+xH/.\0\x7f";

fn mutate(rng: &mut Rng, input: &mut Vec<u8>) {
    if input.is_empty() {
        input.extend_from_slice(b"GET / HTTP/1.1\r\n\r\n");
    }
    match rng.below(8) {
        0 => {
            let at = rng.below(input.len());
            input[at] = rng.byte();
        }
        1 => {
            let at = rng.below(input.len());
            let b = SPICE[rng.below(SPICE.len())];
            input.insert(at, b);
        }
        2 => {
            let at = rng.below(input.len());
            input.remove(at);
        }
        3 => {
            let at = rng.below(input.len());
            let run = 1 + rng.below(8);
            let b = SPICE[rng.below(SPICE.len())];
            for _ in 0..run {
                input.insert(at.min(input.len()), b);
            }
        }
        4 => {
            // Splice in a piece of another seed.
            let other = SEEDS[rng.below(SEEDS.len())].as_bytes();
            let from = rng.below(other.len());
            let to = (from + 1 + rng.below(other.len() - from)).min(other.len());
            let at = rng.below(input.len());
            let tail = input.split_off(at);
            input.extend_from_slice(&other[from..to]);
            input.extend_from_slice(&tail);
        }
        5 => {
            // Duplicate a header-ish line.
            if let Some(nl) = super::common::find(input, b"\r\n") {
                let line = input[..nl + 2].to_vec();
                let at = rng.below(input.len());
                let tail = input.split_off(at);
                input.extend_from_slice(&line);
                input.extend_from_slice(&tail);
            }
        }
        6 => {
            let at = rng.below(input.len());
            input.truncate(at.max(1));
        }
        _ => {
            let digits = b"0123456789abcdefABCDEF+- \t";
            let at = rng.below(input.len());
            input[at] = digits[rng.below(digits.len())];
        }
    }
    input.truncate(8 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_request_parser_survives_mutation() {
    let addr = serve_with(|s| {
        s.with_body_idle_timeout(Duration::from_millis(150))
            .with_body_limit(256 * 1024)
    })
    .await;
    let mut rng = Rng(seed());
    let stop = Instant::now() + budget(15);
    let mut cases = 0u64;

    while Instant::now() < stop {
        let mut input = SEEDS[rng.below(SEEDS.len())].as_bytes().to_vec();
        for _ in 0..1 + rng.below(6) {
            mutate(&mut rng, &mut input);
        }
        cases += 1;

        match probe(addr, &input).await {
            Err(why) => {
                let path = save("parser-repro.bin", &input);
                panic!("{why}\ncase {cases}, seed {:#x}\nreproducer: {path}\ninput: {:?}", seed(), String::from_utf8_lossy(&input));
            }
            Ok(out) => {
                if let Err(why) = check_shape(&out) {
                    let path = save("parser-repro.bin", &input);
                    panic!("{why}\ncase {cases}, seed {:#x}\nreproducer: {path}\ninput: {:?}", seed(), String::from_utf8_lossy(&input));
                }
            }
        }

        if cases % 64 == 0 {
            if let Err(why) = canary(addr).await {
                let path = save("parser-repro.bin", &input);
                panic!("{why} after case {cases}\nreproducer: {path}");
            }
        }
    }
    assert!(cases > 0, "no fuzz cases ran");
    eprintln!("parser fuzz: {cases} cases, seed {:#x}", seed());
}

// -- chunked decoder, with an oracle ------------------------------------

const MAX_CHUNK_LINE: usize = 32;
const MAX_TRAILERS: usize = 8 * 1024;

/// A strict reference decoder. `None` means the server must not answer 200.
fn reference(mut input: &[u8]) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    loop {
        let end = find(input, b"\r\n")?;
        if end > MAX_CHUNK_LINE {
            return None;
        }
        let line = &input[..end];
        let size_text = line.split(|b| *b == b';').next().unwrap_or(line);
        if size_text.is_empty() || !size_text.iter().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let mut size: usize = 0;
        for b in size_text {
            let digit = (*b as char).to_digit(16)? as usize;
            size = size.checked_mul(16)?.checked_add(digit)?;
        }
        input = &input[end + 2..];

        if size == 0 {
            let mut used = 0usize;
            loop {
                let line_end = find(input, b"\r\n")?;
                used += line_end + 2;
                if used > MAX_TRAILERS {
                    return None;
                }
                input = &input[line_end + 2..];
                if line_end == 0 {
                    return Some(body);
                }
            }
        }

        if input.len() < size + 2 {
            return None;
        }
        body.extend_from_slice(&input[..size]);
        if &input[size..size + 2] != b"\r\n" {
            return None;
        }
        input = &input[size + 2..];
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    super::common::find(haystack, needle)
}

fn random_chunked(rng: &mut Rng) -> Vec<u8> {
    let mut out = Vec::new();
    for _ in 0..1 + rng.below(4) {
        let size = rng.below(40);
        let spelling = match rng.below(6) {
            0 => format!("{size:x}"),
            1 => format!("{size:X}"),
            2 => format!("{:08x}", size),
            3 => format!("{size:x};ext=1"),
            4 => format!("{size:x};{}", "p".repeat(rng.below(40))),
            _ => format!("{size:x}"),
        };
        out.extend_from_slice(spelling.as_bytes());
        out.extend_from_slice(b"\r\n");
        for i in 0..size {
            out.push(b'a' + (i % 26) as u8);
        }
        out.extend_from_slice(b"\r\n");
        if size == 0 {
            break;
        }
    }
    if !out.ends_with(b"0\r\n") {
        out.extend_from_slice(b"0\r\n");
    }
    match rng.below(4) {
        0 => out.extend_from_slice(b"\r\n"),
        1 => out.extend_from_slice(b"X-A: 1\r\n\r\n"),
        2 => out.extend_from_slice(b"X-A: 1\r\nX-B: 2\r\n\r\n"),
        _ => out.extend_from_slice(b"\r\n"),
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_chunked_decoder_agrees_with_a_strict_reference() {
    let addr = serve_with(|s| {
        s.with_body_idle_timeout(Duration::from_millis(150))
            .with_body_limit(256 * 1024)
    })
    .await;
    let mut rng = Rng(seed() ^ 0x9e37_79b9);
    let stop = Instant::now() + budget(15);
    let mut cases = 0u64;
    let mut accepted = 0u64;

    while Instant::now() < stop {
        let mut chunks = random_chunked(&mut rng);
        for _ in 0..rng.below(3) {
            mutate(&mut rng, &mut chunks);
        }
        if chunks.len() > 4096 {
            continue;
        }
        cases += 1;

        let mut request =
            b"POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
                .to_vec();
        request.extend_from_slice(&chunks);

        let out = match probe(addr, &request).await {
            Ok(out) => out,
            Err(why) => {
                let path = save("chunked-repro.bin", &request);
                panic!("{why}\ncase {cases}\nreproducer: {path}\nchunks: {:?}", String::from_utf8_lossy(&chunks));
            }
        };
        if let Err(why) = check_shape(&out) {
            let path = save("chunked-repro.bin", &request);
            panic!("{why}\nreproducer: {path}");
        }

        let served_200 = out.starts_with(b"HTTP/1.1 200");
        let expect = reference(&chunks);

        match (&expect, served_200) {
            (Some(want), true) => {
                accepted += 1;
                let end = find(&out, b"\r\n\r\n").unwrap();
                let got = &out[end + 4..];
                // The /echo handler round trips through from_utf8_lossy, so
                // a mutated byte that is not valid UTF-8 comes back as
                // U+FFFD. That is the handler, not the decoder, so the
                // reference goes through the same conversion before the
                // comparison. Framing differences still show up; byte
                // transparency is not what this target measures.
                let want_lossy = String::from_utf8_lossy(want).into_owned();
                let got_text = String::from_utf8_lossy(got);
                if got_text != want_lossy {
                    let path = save("chunked-repro.bin", &request);
                    panic!(
                        "decoded body differs from the reference\nreproducer: {path}\nchunks: {:?}\nwanted {} bytes {:?}\ngot {} bytes {:?}",
                        String::from_utf8_lossy(&chunks),
                        want_lossy.len(),
                        want_lossy,
                        got_text.len(),
                        got_text
                    );
                }
            }
            (None, true) => {
                let path = save("chunked-repro.bin", &request);
                panic!(
                    "the server accepted a chunked body a strict decoder rejects\nreproducer: {path}\nchunks: {:?}",
                    String::from_utf8_lossy(&chunks)
                );
            }
            // The server may legitimately be stricter than the reference,
            // for example on limits the reference does not model, so a
            // rejection of something the reference accepts is noted but
            // not failed here.
            _ => {}
        }
    }
    assert!(cases > 0, "no chunked cases ran");
    eprintln!("chunked fuzz: {cases} cases, {accepted} accepted, seed {:#x}", seed());
}
