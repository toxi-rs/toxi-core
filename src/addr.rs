//! Whatever you'd naturally write for an address.
//!
//! A quickstart should not have to spell out `std::net::SocketAddr::from(([127,
//! 0, 0, 1], 8080))` before it can say hello. Anything here that reads like an
//! address is one:
//!
//! ```rust,no_run
//! use toxi_core::{ListenAddr, Result, Router, Server};
//!
//! async fn serve(addr: impl ListenAddr) -> Result<()> {
//!     Server::new(Router::new()).listen(addr).await
//! }
//!
//! # async fn example() -> Result<()> {
//! serve(8080).await?;
//! serve("0.0.0.0:8080").await?;
//! serve("localhost:3000").await?;
//! serve(([0, 0, 0, 0], 80)).await?;
//! # Ok(())
//! # }
//! ```
//!
//! On unix, a path prefixed with `unix:` or a [`Path`](std::path::Path)
//! listens on a unix domain socket instead:
//!
//! ```rust,no_run
//! # use toxi_core::{Result, Router, Server};
//! # async fn example() -> Result<()> {
//! # #[cfg(unix)]
//! Server::new(Router::new()).listen("unix:/run/app.sock").await?;
//! # #[cfg(unix)]
//! Server::new(Router::new()).listen(std::path::Path::new("/run/app.sock")).await?;
//! # Ok(())
//! # }
//! ```
//!
//! Or say nothing at all and let `toxi.toml` and the environment decide:
//!
//! ```rust,no_run
//! # use toxi_core::{Result, Router, Server};
//! # async fn example() -> Result<()> {
//! Server::new(Router::new()).run().await
//! # }
//! ```

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::path::PathBuf;

use crate::error::{Error, Result};

/// Where a server listens: a TCP address or, on unix, a socket file.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ListenTarget {
    /// A TCP address.
    Tcp(SocketAddr),
    /// A unix domain socket at this path.
    #[cfg(unix)]
    Unix(PathBuf),
}

impl std::fmt::Display for ListenTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ListenTarget::Tcp(addr) => write!(f, "{addr}"),
            #[cfg(unix)]
            ListenTarget::Unix(path) => write!(f, "unix:{}", path.display()),
        }
    }
}

/// Something that names an address to listen on.
///
/// Implemented for ports, strings, tuples and `SocketAddr` itself, so the call
/// site can be as short as the situation allows. On unix, `"unix:/path"`,
/// `&Path` and `PathBuf` name a unix domain socket.
pub trait ListenAddr {
    /// Resolve to a TCP address, or explain what could not be read.
    ///
    /// A unix socket path has no TCP address and is an error here; use
    /// [`listen_target`](Self::listen_target) to accept both.
    fn listen_addr(self) -> Result<SocketAddr>;

    /// Resolve to a TCP address or a unix socket path.
    fn listen_target(self) -> Result<ListenTarget>
    where
        Self: Sized,
    {
        self.listen_addr().map(ListenTarget::Tcp)
    }
}

impl ListenAddr for ListenTarget {
    fn listen_addr(self) -> Result<SocketAddr> {
        match self {
            ListenTarget::Tcp(addr) => Ok(addr),
            #[cfg(unix)]
            ListenTarget::Unix(path) => Err(not_tcp(&path)),
        }
    }

    fn listen_target(self) -> Result<ListenTarget> {
        Ok(self)
    }
}

impl ListenAddr for SocketAddr {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(self)
    }
}

/// A bare port listens on loopback, which is what you want while developing.
/// Reach for `"0.0.0.0:8080"` to accept traffic from elsewhere.
impl ListenAddr for u16 {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, self)))
    }
}

impl ListenAddr for (IpAddr, u16) {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(SocketAddr::from(self))
    }
}

impl ListenAddr for (Ipv4Addr, u16) {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(SocketAddr::from(self))
    }
}

impl ListenAddr for (Ipv6Addr, u16) {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(SocketAddr::from(self))
    }
}

impl ListenAddr for ([u8; 4], u16) {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(SocketAddr::from(self))
    }
}

impl ListenAddr for ([u16; 8], u16) {
    fn listen_addr(self) -> Result<SocketAddr> {
        Ok(SocketAddr::from(self))
    }
}

impl ListenAddr for &str {
    fn listen_addr(self) -> Result<SocketAddr> {
        parse_str(self)
    }

    fn listen_target(self) -> Result<ListenTarget> {
        target_str(self)
    }
}

impl ListenAddr for String {
    fn listen_addr(self) -> Result<SocketAddr> {
        parse_str(&self)
    }

    fn listen_target(self) -> Result<ListenTarget> {
        target_str(&self)
    }
}

impl ListenAddr for &String {
    fn listen_addr(self) -> Result<SocketAddr> {
        parse_str(self)
    }

    fn listen_target(self) -> Result<ListenTarget> {
        target_str(self)
    }
}

impl ListenAddr for (&str, u16) {
    fn listen_addr(self) -> Result<SocketAddr> {
        resolve(self)
    }
}

#[cfg(unix)]
impl ListenAddr for &std::path::Path {
    fn listen_addr(self) -> Result<SocketAddr> {
        Err(not_tcp(self))
    }

    fn listen_target(self) -> Result<ListenTarget> {
        Ok(ListenTarget::Unix(self.to_path_buf()))
    }
}

#[cfg(unix)]
impl ListenAddr for PathBuf {
    fn listen_addr(self) -> Result<SocketAddr> {
        Err(not_tcp(&self))
    }

    fn listen_target(self) -> Result<ListenTarget> {
        Ok(ListenTarget::Unix(self))
    }
}

/// The prefix that marks a string as a unix socket path.
const UNIX_PREFIX: &str = "unix:";

fn target_str(text: &str) -> Result<ListenTarget> {
    let trimmed = text.trim();
    match trimmed.strip_prefix(UNIX_PREFIX) {
        Some(path) => unix_target(path),
        None => parse_str(trimmed).map(ListenTarget::Tcp),
    }
}

#[cfg(unix)]
fn unix_target(path: &str) -> Result<ListenTarget> {
    if path.is_empty() {
        return Err(Error::InternalServerError("unix: needs a socket path after it".into()));
    }
    Ok(ListenTarget::Unix(PathBuf::from(path)))
}

#[cfg(not(unix))]
fn unix_target(path: &str) -> Result<ListenTarget> {
    Err(Error::InternalServerError(format!(
        "cannot listen on unix:{path}: unix domain sockets need a unix target"
    )))
}

fn not_tcp(path: &std::path::Path) -> Error {
    Error::InternalServerError(format!(
        "unix:{} is a unix socket, not a TCP address",
        path.display()
    ))
}

/// `"8080"`, `"127.0.0.1:8080"`, `"[::1]:8080"` and `"localhost:3000"` all work.
fn parse_str(text: &str) -> Result<SocketAddr> {
    let text = text.trim();

    if let Some(path) = text.strip_prefix(UNIX_PREFIX) {
        return Err(not_tcp(std::path::Path::new(path)));
    }

    if let Ok(addr) = text.parse::<SocketAddr>() {
        return Ok(addr);
    }

    // A bare port, so that `listen("8080")` behaves like `listen(8080)`.
    if let Ok(port) = text.parse::<u16>() {
        return port.listen_addr();
    }

    // A name that needs resolving, such as `localhost:3000`.
    resolve(text)
}

fn resolve(target: impl ToSocketAddrs + std::fmt::Debug) -> Result<SocketAddr> {
    let described = format!("{target:?}");
    let mut found = target
        .to_socket_addrs()
        .map_err(|e| Error::InternalServerError(format!("cannot listen on {described}: {e}")))?;

    found.next().ok_or_else(|| {
        Error::InternalServerError(format!("{described} did not resolve to any address"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bare_port_listens_on_loopback() {
        let addr = 8080.listen_addr().unwrap();
        assert_eq!(addr, SocketAddr::from(([127, 0, 0, 1], 8080)));
    }

    #[test]
    fn a_port_written_as_text_means_the_same_thing() {
        assert_eq!(
            "8080".listen_addr().unwrap(),
            8080u16.listen_addr().unwrap()
        );
    }

    #[test]
    fn a_full_address_is_taken_as_written() {
        assert_eq!(
            "0.0.0.0:80".listen_addr().unwrap(),
            SocketAddr::from(([0, 0, 0, 0], 80))
        );
    }

    #[test]
    fn an_ipv6_address_is_taken_as_written() {
        assert_eq!(
            "[::1]:8080".listen_addr().unwrap(),
            SocketAddr::from((Ipv6Addr::LOCALHOST, 8080))
        );
    }

    #[test]
    fn surrounding_space_is_ignored() {
        assert_eq!(
            "  127.0.0.1:3000  ".listen_addr().unwrap(),
            SocketAddr::from(([127, 0, 0, 1], 3000))
        );
    }

    #[test]
    fn a_tuple_of_octets_works() {
        assert_eq!(
            ([0, 0, 0, 0], 8080).listen_addr().unwrap(),
            SocketAddr::from(([0, 0, 0, 0], 8080))
        );
    }

    #[test]
    fn a_socket_addr_passes_straight_through() {
        let addr = SocketAddr::from(([10, 0, 0, 1], 9000));
        assert_eq!(addr.listen_addr().unwrap(), addr);
    }

    #[test]
    fn localhost_resolves() {
        let addr = "localhost:3000".listen_addr().unwrap();
        assert_eq!(addr.port(), 3000);
        assert!(addr.ip().is_loopback());
    }

    #[test]
    fn a_tcp_address_is_a_tcp_target() {
        assert_eq!(
            "127.0.0.1:3000".listen_target().unwrap(),
            ListenTarget::Tcp(SocketAddr::from(([127, 0, 0, 1], 3000)))
        );
        assert_eq!(
            8080u16.listen_target().unwrap(),
            ListenTarget::Tcp(SocketAddr::from(([127, 0, 0, 1], 8080)))
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_unix_prefix_names_a_socket_file() {
        assert_eq!(
            "unix:/run/app.sock".listen_target().unwrap(),
            ListenTarget::Unix(PathBuf::from("/run/app.sock"))
        );
        assert_eq!(
            String::from(" unix:rel.sock ").listen_target().unwrap(),
            ListenTarget::Unix(PathBuf::from("rel.sock"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_path_names_a_socket_file() {
        let path = std::path::Path::new("/tmp/x.sock");
        assert_eq!(path.listen_target().unwrap(), ListenTarget::Unix(path.to_path_buf()));
        assert_eq!(
            path.to_path_buf().listen_target().unwrap(),
            ListenTarget::Unix(path.to_path_buf())
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_unix_path_has_no_tcp_address() {
        let err = "unix:/run/app.sock".listen_addr().unwrap_err();
        assert!(format!("{err}").contains("not a TCP address"), "{err}");
        assert!(std::path::Path::new("/a.sock").listen_addr().is_err());
    }

    #[cfg(unix)]
    #[test]
    fn an_empty_unix_path_is_refused() {
        assert!("unix:".listen_target().is_err());
    }

    #[test]
    fn nonsense_says_what_was_wrong() {
        let err = "not an address".listen_addr().unwrap_err();
        assert!(
            format!("{err}").contains("not an address"),
            "the message should quote what it was given: {err}"
        );
    }
}
