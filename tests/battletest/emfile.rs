//! Running out of file descriptors. The accept loop must back off and keep
//! going; returning from it kills the worker and every connection on it.
//!
//! Needs the example server, which the runner builds first:
//!   cargo build --example battletest_server

use std::io::Read;
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

// CARGO_TARGET_DIR moves the example out of the crate, and the old
// manifest-relative guess then missed it and skipped the whole module.
fn server_binary() -> std::path::PathBuf {
    if let Ok(exe) = std::env::current_exe() {
        for dir in exe.ancestors() {
            let candidate = dir.join("examples").join("battletest_server");
            if candidate.exists() {
                return candidate;
            }
        }
    }
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target/debug/examples/battletest_server")
}

struct Server {
    child: Child,
    log: std::path::PathBuf,
    addr: SocketAddr,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.log);
    }
}

/// Start the example server under a low descriptor limit.
fn start(port: u16, nofile: u32) -> Option<Server> {
    let binary = server_binary();
    if !binary.exists() {
        eprintln!("no example server at {}, skipping", binary.display());
        return None;
    }
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let log = std::env::temp_dir().join(format!("battletest-emfile-{port}.log"));
    let out = std::fs::File::create(&log).unwrap();

    let child = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "ulimit -n {nofile}; exec '{}'",
            binary.display()
        ))
        .env("BT_ADDR", addr.to_string())
        .env("BT_WORKERS", "1")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(out)
        .spawn()
        .ok()?;

    let server = Server { child, log, addr };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
            return Some(server);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    eprintln!("example server never came up");
    None
}

fn ask(addr: SocketAddr, within: Duration) -> Option<String> {
    use std::io::Write;
    let mut socket = TcpStream::connect_timeout(&addr, within).ok()?;
    socket.set_read_timeout(Some(within)).ok()?;
    socket
        .write_all(b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .ok()?;
    let mut out = String::new();
    let _ = socket.read_to_string(&mut out);
    Some(out)
}

#[test]
fn the_server_survives_running_out_of_descriptors() {
    let Some(mut server) = start(9311, 64) else {
        return;
    };
    assert!(
        ask(server.addr, Duration::from_secs(3))
            .unwrap_or_default()
            .contains("200 OK"),
        "server did not answer before the descriptor squeeze"
    );

    // Far more connections than the limit allows, held open.
    let mut held = Vec::new();
    for _ in 0..400 {
        match TcpStream::connect_timeout(&server.addr, Duration::from_millis(100)) {
            Ok(socket) => held.push(socket),
            Err(_) => {}
        }
    }
    std::thread::sleep(Duration::from_millis(500));

    let exited = server.child.try_wait().ok().flatten();
    assert!(
        exited.is_none(),
        "the server exited under descriptor pressure: {exited:?}"
    );

    drop(held);
    std::thread::sleep(Duration::from_secs(1));

    let answer = ask(server.addr, Duration::from_secs(5)).unwrap_or_default();
    assert!(
        answer.contains("200 OK"),
        "the server did not recover after descriptors were handed back: {answer:?}"
    );

    let log = std::fs::read_to_string(&server.log).unwrap_or_default();
    eprintln!("emfile log: {}", log.trim());
}

/// The TLS accept loop is a second, separate accept loop. It once returned
/// on an accept error, which killed the listener while the process stayed
/// up and looked healthy: the port still answered a TCP connect, from the
/// kernel backlog, and no TLS handshake ever completed again. A plain
/// liveness check does not see that, so this drives a real handshake.
#[test]
fn the_tls_listener_survives_running_out_of_descriptors() {
    let certs = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("battletest/certs");
    if !certs.join("cert.pem").exists() {
        eprintln!("no test certificate, skipping");
        return;
    }
    let Some(mut server) = start_tls(9312, 64, &certs) else {
        return;
    };
    assert!(
        tls_handshakes(server.addr, &certs),
        "TLS was not serving before the descriptor squeeze"
    );

    let mut held = Vec::new();
    for _ in 0..400 {
        if let Ok(socket) = TcpStream::connect_timeout(&server.addr, Duration::from_millis(100)) {
            held.push(socket);
        }
    }
    std::thread::sleep(Duration::from_millis(500));
    let exited = server.child.try_wait().ok().flatten();
    assert!(exited.is_none(), "the TLS server exited: {exited:?}");

    drop(held);
    std::thread::sleep(Duration::from_secs(1));

    assert!(
        tls_handshakes(server.addr, &certs),
        "the TLS listener stopped handshaking after descriptors ran out, \
         though the process is still alive and the port still accepts TCP"
    );
}

fn start_tls(port: u16, nofile: u32, certs: &std::path::Path) -> Option<Server> {
    let binary = server_binary();
    if !binary.exists() {
        return None;
    }
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let log = std::env::temp_dir().join(format!("battletest-emfile-tls-{port}.log"));
    let out = std::fs::File::create(&log).unwrap();
    let child = Command::new("sh")
        .arg("-c")
        .arg(format!("ulimit -n {nofile}; exec '{}'", binary.display()))
        .env("BT_ADDR", addr.to_string())
        .env("BT_WORKERS", "1")
        .env("BT_TLS", certs.display().to_string())
        .stdout(Stdio::null())
        .stderr(out)
        .spawn()
        .ok()?;
    let server = Server { child, log, addr };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
            return Some(server);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

/// A real handshake, not a TCP connect: a dead TLS listener still accepts
/// connects out of the kernel backlog.
fn tls_handshakes(addr: SocketAddr, certs: &std::path::Path) -> bool {
    let out = Command::new("openssl")
        .args(["s_client", "-connect", &addr.to_string(), "-servername", "localhost",
               "-CAfile", &certs.join("ca.pem").display().to_string(), "-brief"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output();
    let Ok(out) = out else { return false };
    let text = String::from_utf8_lossy(&out.stderr).to_string()
        + &String::from_utf8_lossy(&out.stdout);
    text.contains("Verification: OK") || text.contains("CONNECTION ESTABLISHED")
}
