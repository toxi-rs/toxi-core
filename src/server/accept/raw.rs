//! The listener the per-core workers use.
//!
//! A socket stays off every runtime until it is settled which worker serves
//! it, so one that changes hands is registered once, not twice.

use std::net::SocketAddr;

use tokio::net::TcpStream;

use super::Listener;

#[cfg(unix)]
pub(crate) struct WorkerListener(tokio::io::unix::AsyncFd<std::net::TcpListener>);

#[cfg(not(unix))]
pub(crate) struct WorkerListener(tokio::net::TcpListener);

impl WorkerListener {
    /// Must be called inside the worker's runtime.
    pub(crate) fn new(listener: std::net::TcpListener) -> std::io::Result<Self> {
        listener.set_nonblocking(true)?;
        // deprecated for fds of unknown ownership; this one is ours
        #[cfg(unix)]
        #[allow(deprecated)]
        return Ok(Self(tokio::io::unix::AsyncFd::new(listener)?));
        #[cfg(not(unix))]
        return Ok(Self(tokio::net::TcpListener::from_std(listener)?));
    }

    pub(crate) fn bind(addr: SocketAddr, reuseport: bool) -> crate::error::Result<Self> {
        Ok(Self::new(super::bind(addr, reuseport)?.into_std()?)?)
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn accept(listener: &std::net::TcpListener) -> std::io::Result<std::net::TcpStream> {
    use std::os::fd::{AsRawFd, FromRawFd};
    // nonblocking and close-on-exec in the same call
    let fd = unsafe {
        libc::accept4(
            listener.as_raw_fd(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: a fresh descriptor nobody else owns
    Ok(unsafe { std::net::TcpStream::from_raw_fd(fd) })
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn accept(listener: &std::net::TcpListener) -> std::io::Result<std::net::TcpStream> {
    let (stream, _) = listener.accept()?;
    stream.set_nonblocking(true)?;
    Ok(stream)
}

impl Listener for WorkerListener {
    type Io = TcpStream;
    type Moved = std::net::TcpStream;

    fn accept_io(&self) -> impl std::future::Future<Output = std::io::Result<TcpStream>> + Send {
        async move { TcpStream::from_std(self.accept_raw().await?) }
    }

    #[cfg(unix)]
    fn accept_raw(&self) -> impl std::future::Future<Output = std::io::Result<std::net::TcpStream>> + Send {
        async move {
            loop {
                let mut ready = self.0.readable().await?;
                if let Ok(result) = ready.try_io(|fd| accept(fd.get_ref())) {
                    return result;
                }
            }
        }
    }

    #[cfg(not(unix))]
    fn accept_raw(&self) -> impl std::future::Future<Output = std::io::Result<std::net::TcpStream>> + Send {
        async move { self.0.accept().await?.0.into_std() }
    }

    fn tune(stream: &TcpStream) {
        let _ = stream.set_nodelay(true);
    }

    fn peer(stream: &TcpStream) -> Option<crate::PeerAddr> {
        stream.peer_addr().ok().map(crate::PeerAddr::from)
    }

    fn detach(io: TcpStream) -> std::io::Result<std::net::TcpStream> {
        io.into_std()
    }

    fn attach(moved: std::net::TcpStream) -> std::io::Result<TcpStream> {
        TcpStream::from_std(moved)
    }
}
