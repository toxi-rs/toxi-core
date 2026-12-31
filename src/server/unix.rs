//! Serving on a unix domain socket.
//!
//! Same accept loop, connection cap, timeouts and drain as TCP. What is
//! different is the socket file: one left behind by a process that died is
//! replaced, one a live server still answers on is not, and ours is removed
//! when the listener closes.
//!
//! A unix connection has no IP address. Its requests still carry a
//! [`PeerAddr`](crate::PeerAddr), one that says unix and has no IP. Behind
//! a proxy, the client address is in the header the proxy sets.

use std::io::ErrorKind;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use tokio::net::{UnixListener, UnixStream};
use tower_service::Service;

use super::accept::{self, Listener};
use super::{bound, Server};
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse};

/// A bound unix listener that removes its socket file when dropped.
pub(crate) struct UnixSocket {
    listener: UnixListener,
    path: PathBuf,
    // dev and inode of the file we created, so a socket a successor bound
    // at the same path is never the one removed
    id: (u64, u64),
}

impl Listener for UnixSocket {
    type Io = UnixStream;
    type Moved = std::os::unix::net::UnixStream;

    fn accept_io(&self) -> impl std::future::Future<Output = std::io::Result<UnixStream>> + Send {
        async move { self.listener.accept().await.map(|(stream, _)| stream) }
    }

    fn peer(stream: &UnixStream) -> Option<crate::PeerAddr> {
        let path = stream
            .peer_addr()
            .ok()
            .and_then(|a| a.as_pathname().map(Path::to_path_buf));
        Some(crate::PeerAddr::unix(path))
    }

    fn detach(io: UnixStream) -> std::io::Result<Self::Moved> {
        io.into_std()
    }

    fn attach(moved: Self::Moved) -> std::io::Result<UnixStream> {
        UnixStream::from_std(moved)
    }
}

impl Drop for UnixSocket {
    fn drop(&mut self) {
        if let Ok(meta) = std::fs::symlink_metadata(&self.path) {
            if (meta.dev(), meta.ino()) == self.id {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
}

fn failed(path: &Path, why: impl std::fmt::Display) -> Error {
    Error::InternalServerError(format!("cannot listen on unix:{}: {why}", path.display()))
}

/// Bind `path`, replacing a stale socket file, then apply `mode`.
pub(crate) fn bind(path: &Path, mode: Option<u32>) -> Result<UnixSocket> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if !meta.file_type().is_socket() => {
            return Err(failed(path, "a file that is not a socket is already there"));
        }
        Ok(_) => match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => return Err(failed(path, "another server is listening on it")),
            // nobody home: left behind by a process that is gone
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path).map_err(|e| failed(path, e))?;
                log::info!("removed a stale socket file at {}", path.display());
            }
            Err(e) => return Err(failed(path, e)),
        },
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(failed(path, e)),
    }

    let listener = UnixListener::bind(path).map_err(|e| failed(path, e))?;
    let meta = std::fs::symlink_metadata(path).map_err(|e| failed(path, e))?;
    let socket = UnixSocket {
        listener,
        path: path.to_path_buf(),
        id: (meta.dev(), meta.ino()),
    };
    if let Some(mode) = mode {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .map_err(|e| failed(path, e))?;
    }
    Ok(socket)
}

impl<S> Server<S>
where
    S: Service<ToxiRequest, Response = ToxiResponse, Error = Error> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
{
    /// One accept loop on the surrounding runtime. SO_REUSEPORT has no
    /// meaning for a unix socket, so `workers` does not apply here.
    pub(super) async fn serve_unix(mut self, path: PathBuf, stop: Option<bound::Stop>) -> Result<()> {
        let version_str = self.version_str();
        let grace = self.shutdown_grace;
        let drain_delay = self.drain_delay;
        let socket = bind(&path, self.unix_mode)?;

        let cap = self.connection_cap(1);
        let (shutdown, _stopped) = std::mem::take(&mut self.hooks).channel(stop);
        let serving = self.into_serving(cap);

        log::info!("Listening on unix:{} ({version_str})", path.display());
        accept::accept_loop(socket, serving, shutdown, grace, drain_delay, true).await
    }
}

#[cfg(test)]
#[path = "unix_tests.rs"]
mod tests;
