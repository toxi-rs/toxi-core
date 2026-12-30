//! Values made once per worker thread.
//!
//! The server runs one single-threaded runtime per core and serves each
//! connection start to finish on the thread that took it. A client opened
//! in `main` lives on the main runtime instead, and one that drives its
//! socket from a background task (tokio-postgres, a redis multiplexer)
//! then costs two trips between threads per call, each waiting its turn on
//! a busy worker. [`PerWorker`] opens the client on the worker that uses
//! it, so the background task runs on that thread too.
//!
//! ```rust,no_run
//! use std::sync::Arc;
//! use toxi_core::{worker::PerWorker, Error, Result, Router, State, ToxiResponse};
//!
//! struct Db; // a pool of your driver's connections
//! async fn connect(_url: &str, _connections: usize) -> Option<Db> { Some(Db) }
//!
//! async fn rows(State(db): State<PerWorker<Arc<Db>>>) -> Result<ToxiResponse> {
//!     let _db = db.get().await.ok_or_else(|| Error::ServiceUnavailable("no database".into()))?;
//!     Ok(ToxiResponse::text("..."))
//! }
//!
//! # fn build() -> Router {
//! // the budget for the whole process, shared out between workers
//! let each = 64usize.div_ceil(toxi_core::worker::default_count());
//! let db = PerWorker::new(move || async move { connect("postgres://...", each).await.map(Arc::new) });
//! let mut router = Router::new();
//! router.with_state(db);
//! router.get("/rows", rows);
//! # router }
//! ```

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::OnceCell;

type Init<T> = dyn Fn() -> Pin<Box<dyn Future<Output = Option<T>> + Send>> + Send + Sync;

/// A value each worker thread makes for itself, the first time it asks.
///
/// Clones share the recipe: whichever clone a thread asks through, it gets
/// the value that thread made. `None` from the recipe is not kept, so a
/// database that was down is tried again on the next call.
pub struct PerWorker<T> {
    id: usize,
    init: Arc<Init<T>>,
}

impl<T> Clone for PerWorker<T> {
    fn clone(&self) -> Self {
        Self { id: self.id, init: self.init.clone() }
    }
}

thread_local! {
    // one cell per PerWorker, keyed by its id
    static MADE: RefCell<HashMap<usize, Box<dyn Any>>> = RefCell::new(HashMap::new());
}

static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

impl<T: Clone + Send + Sync + 'static> PerWorker<T> {
    /// How to make the value. Runs at most once per thread, unless it
    /// returns `None`.
    pub fn new<F, Fut>(init: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<T>> + Send + 'static,
    {
        Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            init: Arc::new(move || Box::pin(init())),
        }
    }

    /// This thread's value, made now if it has none yet. Callers that
    /// arrive while it is being made wait for the same one.
    pub async fn get(&self) -> Option<T> {
        let cell = MADE.with(|made| {
            made.borrow_mut()
                .entry(self.id)
                .or_insert_with(|| Box::new(Arc::new(OnceCell::<T>::new())))
                .downcast_ref::<Arc<OnceCell<T>>>()
                .expect("one type per id")
                .clone()
        });
        cell.get_or_try_init(|| async { (self.init)().await.ok_or(()) })
            .await
            .ok()
            .cloned()
    }
}

impl<T> std::fmt::Debug for PerWorker<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PerWorker").field("id", &self.id).finish()
    }
}

/// How many workers a server starts when `workers` is not set: one per
/// core this process may run on. For sharing out a budget, a pool's
/// connections say, between them.
pub fn default_count() -> usize {
    crate::server::accept::default_workers()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[tokio::test]
    async fn one_value_per_thread() {
        let made = Arc::new(AtomicUsize::new(0));
        let counter = made.clone();
        let local = PerWorker::new(move || {
            let n = counter.fetch_add(1, Ordering::Relaxed);
            async move { Some(n) }
        });
        assert_eq!(local.get().await, Some(0));
        assert_eq!(local.clone().get().await, Some(0));

        let other = local.clone();
        let there = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(other.get())
        })
        .join()
        .unwrap();
        assert_eq!(there, Some(1));
        assert_eq!(made.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn none_is_tried_again() {
        let tries = Arc::new(AtomicUsize::new(0));
        let counter = tries.clone();
        let local = PerWorker::new(move || {
            let n = counter.fetch_add(1, Ordering::Relaxed);
            async move { (n > 0).then_some("up") }
        });
        assert_eq!(local.get().await, None);
        assert_eq!(local.get().await, Some("up"));
        assert_eq!(local.get().await, Some("up"));
        assert_eq!(tries.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn two_of_them_do_not_mix() {
        let a = PerWorker::new(|| async { Some(1u8) });
        let b = PerWorker::new(|| async { Some("b") });
        assert_eq!(a.get().await, Some(1));
        assert_eq!(b.get().await, Some("b"));
    }
}
