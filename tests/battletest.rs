//! Adversarial harness for the HTTP/1.1 connection loop.
//!
//! Run everything with `crates/battletest/run.sh`, or on its own with
//! `cargo test --test battletest`.
//!
//! The modules, roughly in order of how much they are worth:
//!   deadlock   one request, nothing else sent, response must still arrive
//!   pipeline   N requests in, exactly N responses out, in order
//!   memory     RSS bounds while a client pipelines and never reads
//!   slowreader short writes against a narrow window
//!   smuggling  the framing fixes from BREAKING-4.0.0.md
//!   headers    Host rules, response splitting, the h2 preface check
//!   limits     sizes, timeouts, the connection cap
//!   fuzz       bounded mutation of the parser and the chunked decoder
#![cfg(feature = "h1")]

#[path = "battletest/common.rs"]
mod common;
#[path = "battletest/deadlock.rs"]
mod deadlock;
#[path = "battletest/mtls.rs"]
mod mtls;
#[path = "battletest/fuzz.rs"]
mod fuzz;
#[path = "battletest/headers.rs"]
mod headers;
#[path = "battletest/limits.rs"]
mod limits;
#[path = "battletest/memory.rs"]
mod memory;
#[path = "battletest/pipeline.rs"]
mod pipeline;
#[path = "battletest/slowreader.rs"]
mod slowreader;
#[path = "battletest/smuggling.rs"]
mod smuggling;
#[path = "battletest/tls.rs"]
mod tls;
#[path = "battletest/emfile.rs"]
mod emfile;
#[path = "battletest/errors.rs"]
mod errors;
