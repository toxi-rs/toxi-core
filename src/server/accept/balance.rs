//! Evening out connections between workers.
//!
//! SO_REUSEPORT picks a worker by hashing the connection's addresses, and a
//! hash only spreads evenly over large numbers. With 64 workers and a
//! thousand keep-alive connections one worker can end up with half again the
//! average while another sits idle, and under steady load the busy one sets
//! the latency for everybody on it. So each worker counts what it serves,
//! and one that is ahead of the least loaded passes the new connection over.
//! The kernel's choice stands most of the time; a move costs one channel
//! send and moving the socket between two epoll sets.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::OwnedSemaphorePermit;

use super::Listener;

/// A connection's slot under the connection cap.
pub(crate) type Permit = Option<OwnedSemaphorePermit>;

/// A connection on its way to another worker, with its slot under the cap.
pub(crate) type Moving<M> = (M, Permit);

/// A connection this worker serves, counted here while it lives.
pub(crate) type Here<L> = (<L as Listener>::Io, Permit, Option<Counted<<L as Listener>::Moved>>);

// one cache line each, or every accept bounces the others' lines
#[repr(align(64))]
struct Slot(AtomicUsize);

pub(crate) struct Balance<M> {
    live: Box<[Slot]>,
    inbox: Box<[UnboundedSender<Moving<M>>]>,
}

/// One worker's view: who it is, and its inbox.
pub(crate) struct Peers<M> {
    pub balance: Arc<Balance<M>>,
    pub index: usize,
    pub inbox: UnboundedReceiver<Moving<M>>,
}

impl<M> Balance<M> {
    /// A balance for `count` workers and each worker's half of it.
    pub(crate) fn split(count: usize) -> Vec<Peers<M>> {
        let mut senders = Vec::with_capacity(count);
        let mut receivers = Vec::with_capacity(count);
        for _ in 0..count {
            let (tx, rx) = unbounded_channel();
            senders.push(tx);
            receivers.push(rx);
        }
        let balance = Arc::new(Balance {
            live: (0..count).map(|_| Slot(AtomicUsize::new(0))).collect(),
            inbox: senders.into_boxed_slice(),
        });
        receivers
            .into_iter()
            .enumerate()
            .map(|(index, inbox)| Peers { balance: balance.clone(), index, inbox })
            .collect()
    }

    /// Where a connection accepted by `me` should be served. Counts it there.
    pub(crate) fn place(&self, me: usize) -> usize {
        let mine = self.live[me].0.load(Ordering::Relaxed);
        let mut best = me;
        let mut least = mine;
        for (i, slot) in self.live.iter().enumerate() {
            let n = slot.0.load(Ordering::Relaxed);
            if n < least {
                least = n;
                best = i;
            }
        }
        // within one is even enough, and keeps a quiet server from
        // shuffling every connection
        let to = if least + 1 < mine { best } else { me };
        self.live[to].0.fetch_add(1, Ordering::Relaxed);
        to
    }

    /// Hand a connection to worker `to`. Gives it back if that worker has
    /// stopped taking them.
    pub(crate) fn send(&self, to: usize, moving: Moving<M>) -> Result<(), Moving<M>> {
        self.inbox[to].send(moving).map_err(|e| e.0)
    }

    /// Move one count from `from` to `to`, after a send that bounced.
    pub(crate) fn recount(&self, from: usize, to: usize) {
        self.live[from].0.fetch_sub(1, Ordering::Relaxed);
        self.live[to].0.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn live(&self, i: usize) -> usize {
        self.live[i].0.load(Ordering::Relaxed)
    }
}

/// Holds a worker's count for as long as the connection lives.
pub(crate) struct Counted<M> {
    balance: Arc<Balance<M>>,
    index: usize,
}

impl<M> Counted<M> {
    pub(crate) fn new(balance: Arc<Balance<M>>, index: usize) -> Self {
        Self { balance, index }
    }
}

impl<M> Drop for Counted<M> {
    fn drop(&mut self) {
        self.balance.live[self.index].0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A fresh connection, on this runtime already or on none yet.
pub(crate) enum Accepted<L: Listener> {
    Io(L::Io),
    Raw(L::Moved),
}

impl<L: Listener> Accepted<L> {
    fn into_io(self) -> std::io::Result<L::Io> {
        match self {
            Accepted::Io(io) => Ok(io),
            Accepted::Raw(moved) => L::attach(moved),
        }
    }

    fn into_moved(self) -> std::io::Result<L::Moved> {
        match self {
            Accepted::Io(io) => L::detach(io),
            Accepted::Raw(moved) => Ok(moved),
        }
    }
}

/// The next connection. Workers that balance take it raw, so it is put on
/// a runtime only once, where it will be served.
pub(crate) async fn next<L: Listener>(listener: &L, balanced: bool) -> std::io::Result<Accepted<L>> {
    if balanced {
        listener.accept_raw().await.map(Accepted::Raw)
    } else {
        listener.accept_io().await.map(Accepted::Io)
    }
}

/// Decide who serves a fresh connection. `None` when it went to another
/// worker, or was lost on the way.
pub(crate) fn settle<L: Listener>(
    peers: &Option<Peers<L::Moved>>,
    conn: Accepted<L>,
    permit: Permit,
) -> Option<Here<L>> {
    let lost = |e: std::io::Error| log::debug!("could not place a connection: {e}");
    let Some(p) = peers else {
        return conn.into_io().map_err(lost).ok().map(|io| (io, permit, None));
    };
    let (b, me) = (&p.balance, p.index);
    let to = b.place(me);
    if to == me {
        let counted = Counted::new(b.clone(), me);
        return conn.into_io().map_err(lost).ok().map(|io| (io, permit, Some(counted)));
    }
    let moved = match conn.into_moved() {
        Ok(moved) => moved,
        Err(e) => {
            lost(e);
            drop(Counted::new(b.clone(), to));
            return None;
        }
    };
    match b.send(to, (moved, permit)) {
        Ok(()) => None,
        // that worker is shutting down; serve it here
        Err((moved, permit)) => {
            b.recount(to, me);
            let counted = Counted::new(b.clone(), me);
            L::attach(moved).map_err(lost).ok().map(|io| (io, permit, Some(counted)))
        }
    }
}

/// Next connection another worker passed over, or never without peers.
pub(crate) async fn moved_in<M>(peers: &mut Option<Peers<M>>) -> Option<Moving<M>> {
    match peers {
        Some(p) => p.inbox.recv().await,
        None => std::future::pending().await,
    }
}

/// Take in a connection another worker passed over. It was counted here
/// when it was sent.
pub(crate) fn take<L: Listener>((moved, permit): Moving<L::Moved>, peers: &Option<Peers<L::Moved>>) -> Option<Here<L>> {
    let counted = peers.as_ref().map(|p| Counted::new(p.balance.clone(), p.index));
    match L::attach(moved) {
        Ok(io) => Some((io, permit, counted)),
        Err(e) => {
            log::debug!("could not take a moved connection: {e}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_ahead_passes_connections_on() {
        let peers = Balance::<()>::split(4);
        let b = peers[0].balance.clone();
        // the kernel sends everything to worker 0
        let placed: Vec<usize> = (0..40).map(|_| b.place(0)).collect();
        let counts: Vec<usize> = (0..4).map(|i| b.live(i)).collect();
        let (lo, hi) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
        assert!(hi - lo <= 2, "{counts:?} {placed:?}");
    }

    #[test]
    fn an_even_spread_stays_where_it_landed() {
        let peers = Balance::<()>::split(3);
        let b = peers[0].balance.clone();
        for i in 0..3 {
            assert_eq!(b.place(i), i);
        }
        assert_eq!(b.place(1), 1, "one ahead is not worth a move");
    }

    #[test]
    fn a_closed_connection_frees_its_count() {
        let peers = Balance::<()>::split(2);
        let b = peers[0].balance.clone();
        let to = b.place(0);
        drop(Counted::new(b.clone(), to));
        assert_eq!(b.live(0) + b.live(1), 0);
    }
}
