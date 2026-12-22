//! The HTTP/3 listener builds its own TLS config, and used to let rustls
//! infer the crypto provider from crate features. With `tls-aws-lc` on,
//! both providers are enabled and the inference panics rather than
//! choosing, so an HTTP/3 server went down on the line that configured it.
//!
//! Run it against the combination that broke:
//! `cargo test --no-default-features --features http3,tls-aws-lc --test http3_tls`

#![cfg(feature = "http3")]

use std::path::PathBuf;

fn certs_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("battletest/certs")
}

#[test]
fn the_listener_configures_tls_whichever_provider_is_compiled_in() {
    let dir = certs_dir();
    if !dir.join("cert.pem").exists() {
        eprintln!("skipping: run battletest/make-certs.sh");
        return;
    }
    let cert = std::fs::read_to_string(dir.join("cert.pem")).expect("cert");
    let key = std::fs::read_to_string(dir.join("key.pem")).expect("key");

    let config = toxi_core::server::http3_server::create_tls_config(&cert, &key)
        .expect("http3 tls config");

    assert_eq!(config.alpn_protocols, vec![b"h3".to_vec()]);
}
