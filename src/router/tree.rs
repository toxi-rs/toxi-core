//! The route table.
//!
//! Routes used to be a vector of compiled regexes per method, walked in
//! registration order until one matched. Every request paid for a regex
//! execution per route it did not match, so dispatch cost grew with the size of
//! the application, and the first pattern registered won even when a later one
//! was a better fit - `/users/me` registered after `/users/:id` could never be
//! reached.
//!
//! This is a prefix tree over path segments instead. A request walks one node
//! per segment whatever the size of the table, and the walk prefers a literal
//! segment over a parameter and a parameter over a catch-all, backtracking when
//! a more specific branch turns out to be a dead end.

use std::sync::Arc;

use hyper::Method;

use super::Endpoint;
use crate::params::Params;

/// One registered handler, with the parameter names its pattern declared.
///
/// Names live on the route rather than on the tree nodes, so two patterns may
/// name the same position differently - `/users/:id` and `/users/:user_id/posts`
/// coexist without either having to win.
#[derive(Clone)]
struct Route {
    handler: Arc<dyn Endpoint>,
    param_names: Arc<[Arc<str>]>,
}

#[derive(Clone, Default)]
struct Node {
    /// Literal segments. Routes have few children at any one position, so a
    /// flat vector beats a hash map: no hashing, and the whole list usually
    /// sits in one cache line.
    statics: Vec<(Box<str>, Node)>,
    /// `:name` - matches exactly one non-empty segment.
    param: Option<Box<Node>>,
    /// `*` or `*name` - matches the entire remainder, slashes included.
    catch_all: Option<Box<Node>>,
    routes: Vec<(Method, Route)>,
}

impl Node {
    fn route_for(&self, method: &Method) -> Option<&Route> {
        self.routes
            .iter()
            .find(|(m, _)| m == method)
            .map(|(_, r)| r)
    }

    /// The method a request should be dispatched under, allowing a `HEAD` to be
    /// served by the `GET` handler.
    fn resolve(&self, method: &Method) -> Option<&Route> {
        self.route_for(method).or_else(|| {
            if method == Method::HEAD {
                self.route_for(&Method::GET)
            } else {
                None
            }
        })
    }
}

/// What a successful match produced.
pub(crate) struct Match<'t> {
    pub(crate) handler: &'t Arc<dyn Endpoint>,
    pub(crate) params: Params,
}

/// The outcome of looking a request up.
pub(crate) enum Lookup<'t> {
    Found(Match<'t>),
    /// The path is routable, but not under this method.
    MethodNotAllowed(Vec<Method>),
    NotFound,
}

#[derive(Clone, Default)]
pub(crate) struct Tree {
    root: Node,
}

impl Tree {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Register `handler` for `method` at `path`.
    ///
    /// Panics on a malformed pattern, which is a programming error at startup
    /// rather than something a request can trigger - the previous
    /// implementation panicked the same way on a pattern that would not
    /// compile to a regex.
    pub(crate) fn insert(&mut self, method: Method, path: &str, handler: Arc<dyn Endpoint>) {
        let mut node = &mut self.root;
        let mut param_names: Vec<Arc<str>> = Vec::new();

        let body = path.strip_prefix('/').unwrap_or(path);
        let mut segments = body.split('/').peekable();

        while let Some(segment) = segments.next() {
            if let Some(name) = segment.strip_prefix('*') {
                assert!(
                    segments.peek().is_none(),
                    "route `{path}`: a `*` catch-all has to be the last segment"
                );
                param_names.push(Arc::from(if name.is_empty() { "*" } else { name }));
                node = node.catch_all.get_or_insert_with(Box::default);
                break;
            }

            if let Some(name) = segment.strip_prefix(':') {
                assert!(
                    !name.is_empty(),
                    "route `{path}`: a `:` parameter needs a name"
                );
                param_names.push(Arc::from(name));
                node = node.param.get_or_insert_with(Box::default);
                continue;
            }

            let existing = node.statics.iter().position(|(s, _)| &**s == segment);
            let index = match existing {
                Some(i) => i,
                None => {
                    node.statics.push((Box::from(segment), Node::default()));
                    node.statics.len() - 1
                }
            };
            node = &mut node.statics[index].1;
        }

        let route = Route {
            handler,
            param_names: Arc::from(param_names),
        };
        match node.routes.iter_mut().find(|(m, _)| *m == method) {
            // Last registration wins, which is what pushing onto a per-method
            // list and scanning it front to back never did.
            Some(slot) => slot.1 = route,
            None => node.routes.push((method, route)),
        }
    }

    /// Find the handler for `method` and `path`.
    pub(crate) fn lookup<'t>(&'t self, method: &Method, path: &str) -> Lookup<'t> {
        let body = path.strip_prefix('/').unwrap_or(path);

        let mut captured: Vec<&str> = Vec::new();
        if let Some(route) = walk(&self.root, Some(body), &mut captured, &|node: &'t Node| {
            node.resolve(method)
        }) {
            let mut params = Params::with_capacity(captured.len());
            for (name, value) in route.param_names.iter().zip(captured.iter()) {
                params.push(name.clone(), *value);
            }
            return Lookup::Found(Match {
                handler: &route.handler,
                params,
            });
        }

        // The path did not route under this method. Walk again without the
        // method filter to tell "no such path" apart from "wrong method" - but
        // only when the answer can matter. An unhandled OPTIONS is a CORS
        // preflight whatever else is registered, so it never needs the second
        // walk.
        if method == Method::OPTIONS {
            return Lookup::NotFound;
        }

        captured.clear();
        match walk(&self.root, Some(body), &mut captured, &|node: &'t Node| {
            (!node.routes.is_empty()).then_some(node)
        }) {
            Some(node) => {
                let mut allowed: Vec<Method> =
                    node.routes.iter().map(|(m, _)| m.clone()).collect();
                if allowed.contains(&Method::GET) && !allowed.contains(&Method::HEAD) {
                    allowed.push(Method::HEAD);
                }
                Lookup::MethodNotAllowed(allowed)
            }
            None => Lookup::NotFound,
        }
    }
}

/// Walk one segment at a time, preferring a literal match, then a parameter,
/// then a catch-all, and backtracking when a branch dead-ends.
///
/// `accept` is a generic parameter rather than a trait object so that the two
/// passes - with and without the method filter - each compile to a direct call.
///
/// `rest` is the part of the path after the slash that introduced the current
/// node, or `None` once the path is spent. Keeping it as a string slice rather
/// than a pre-split vector means a match allocates nothing for the path itself,
/// and lets a catch-all capture the remainder, slashes and all, by value.
fn walk<'t, 'p, F, T>(
    node: &'t Node,
    rest: Option<&'p str>,
    captured: &mut Vec<&'p str>,
    accept: &F,
) -> Option<T>
where
    F: Fn(&'t Node) -> Option<T>,
{
    let Some(rest) = rest else {
        return accept(node);
    };

    let (segment, next) = match rest.find('/') {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };

    if let Some((_, child)) = node.statics.iter().find(|(s, _)| &**s == segment) {
        let mark = captured.len();
        if let Some(hit) = walk(child, next, captured, accept) {
            return Some(hit);
        }
        captured.truncate(mark);
    }

    // A parameter stands for one segment and, like the `([^/]+)` it replaces,
    // will not match an empty one.
    if !segment.is_empty() {
        if let Some(child) = &node.param {
            let mark = captured.len();
            captured.push(segment);
            if let Some(hit) = walk(child, next, captured, accept) {
                return Some(hit);
            }
            captured.truncate(mark);
        }
    }

    if let Some(child) = &node.catch_all {
        if let Some(hit) = accept(child) {
            captured.push(rest);
            return Some(hit);
        }
    }

    None
}
