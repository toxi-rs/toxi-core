//! The address of whoever is on the other end of the connection.
//!
//! Every listener puts a [`PeerAddr`] in each request's extensions: TCP,
//! TLS, HTTP/3 and unix sockets alike. A handler takes it as an extractor,
//! and a layer reads it from `req.extensions()`.
//!
//! ```rust
//! use toxi_core::{PeerAddr, Response, Result};
//!
//! async fn whoami(peer: PeerAddr) -> Result<Response> {
//!     Ok(match peer.ip() {
//!         Some(ip) => Response::text(format!("you are {ip}")),
//!         None => Response::text("you came in over a unix socket"),
//!     })
//! }
//! ```
//!
//! This is the address the socket sees. Behind a proxy or a load balancer
//! that is the proxy, and the client's own address is in whatever header
//! the proxy sets.

use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::extract::FromRequest;
use crate::types::ToxiRequest;

/// The remote end of the connection a request came in on.
///
/// An IP address and port on TCP, TLS and HTTP/3. On a unix socket there
/// is no IP: [`ip`](Self::ip) is `None` and [`unix_path`](Self::unix_path)
/// is the peer's socket path, which is `None` too unless the client bound
/// its end to a file.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PeerAddr(Repr);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Repr {
    Ip(SocketAddr),
    Unix(Option<Arc<Path>>),
}

impl PeerAddr {
    /// A peer on an IP socket.
    pub fn ip_socket(addr: SocketAddr) -> Self {
        PeerAddr(Repr::Ip(addr))
    }

    /// A peer on a unix socket, with the path it bound, if any.
    pub fn unix(path: Option<PathBuf>) -> Self {
        PeerAddr(Repr::Unix(path.map(Arc::from)))
    }

    /// The peer's IP address and port. `None` on a unix socket.
    pub fn socket_addr(&self) -> Option<SocketAddr> {
        match &self.0 {
            Repr::Ip(addr) => Some(*addr),
            Repr::Unix(_) => None,
        }
    }

    /// The peer's IP address. `None` on a unix socket.
    pub fn ip(&self) -> Option<IpAddr> {
        self.socket_addr().map(|a| a.ip())
    }

    /// Whether the request came in over a unix socket.
    pub fn is_unix(&self) -> bool {
        matches!(self.0, Repr::Unix(_))
    }

    /// The path the peer's end of a unix socket is bound to. Most clients
    /// do not bind one, so this is usually `None`.
    pub fn unix_path(&self) -> Option<&Path> {
        match &self.0 {
            Repr::Unix(path) => path.as_deref(),
            Repr::Ip(_) => None,
        }
    }
}

impl From<SocketAddr> for PeerAddr {
    fn from(addr: SocketAddr) -> Self {
        PeerAddr::ip_socket(addr)
    }
}

impl std::fmt::Display for PeerAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Repr::Ip(addr) => write!(f, "{addr}"),
            Repr::Unix(Some(path)) => write!(f, "unix:{}", path.display()),
            Repr::Unix(None) => f.write_str("unix"),
        }
    }
}

/// Fails with a 500 when the request did not come through a toxi listener,
/// for example a router called directly in a test. Take
/// `Option<PeerAddr>` to handle that case yourself.
impl FromRequest for PeerAddr {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        req.extensions()
            .get::<PeerAddr>()
            .cloned()
            .ok_or_else(|| Error::InternalServerError("no peer address on this request".into()))
    }
}

impl FromRequest for Option<PeerAddr> {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        Ok(req.extensions().get::<PeerAddr>().cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ip_and_unix_read_back() {
        let tcp = PeerAddr::from("10.0.0.7:4000".parse::<SocketAddr>().unwrap());
        assert_eq!(tcp.ip(), Some("10.0.0.7".parse().unwrap()));
        assert!(!tcp.is_unix());
        assert_eq!(tcp.to_string(), "10.0.0.7:4000");

        let unix = PeerAddr::unix(None);
        assert!(unix.is_unix());
        assert_eq!(unix.ip(), None);
        assert_eq!(unix.unix_path(), None);
        assert_eq!(unix.to_string(), "unix");
    }
}
