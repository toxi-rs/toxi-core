//! `grpc.health.v1.Health`, the check every load balancer and sidecar asks
//! for.
//!
//! ```rust
//! use toxi_core::grpc::health::{self, HealthRegistry};
//! use toxi_core::Router;
//!
//! let health = HealthRegistry::new();
//! health.set_serving("shop.Catalog");
//!
//! let mut router = Router::new();
//! router.post(health::CHECK, health.handler());
//!
//! // on SIGTERM, before the drain
//! health.set_all_not_serving();
//! ```
//!
//! The empty service name is the process as a whole, which is what a probe
//! configured with no service asks about. It serves from the moment the
//! registry is built, so a service that registers nothing still answers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::error::Result;
use crate::types::{ToxiRequest, ToxiResponse};

/// The method path. `/grpc.health.v1.Health/Check`.
pub const CHECK: &str = "/grpc.health.v1.Health/Check";

/// `grpc.health.v1.HealthCheckRequest`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthCheckRequest {
    #[prost(string, tag = "1")]
    pub service: String,
}

/// `grpc.health.v1.HealthCheckResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthCheckResponse {
    #[prost(enumeration = "ServingStatus", tag = "1")]
    pub status: i32,
}

/// `grpc.health.v1.HealthCheckResponse.ServingStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, prost::Enumeration)]
#[repr(i32)]
pub enum ServingStatus {
    Unknown = 0,
    Serving = 1,
    NotServing = 2,
    ServiceUnknown = 3,
}

impl ServingStatus {
    pub fn is_serving(self) -> bool {
        self == ServingStatus::Serving
    }
}

/// What this process will say when asked.
///
/// Cheap to clone: clones share one table.
#[derive(Clone, Debug)]
pub struct HealthRegistry {
    services: Arc<Mutex<HashMap<String, ServingStatus>>>,
}

impl Default for HealthRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl HealthRegistry {
    /// A registry where the process as a whole is serving and no individual
    /// service is registered yet.
    pub fn new() -> Self {
        let mut services = HashMap::new();
        services.insert(String::new(), ServingStatus::Serving);
        Self {
            services: Arc::new(Mutex::new(services)),
        }
    }

    pub fn set_serving(&self, service: &str) {
        self.set(service, ServingStatus::Serving);
    }

    pub fn set_not_serving(&self, service: &str) {
        self.set(service, ServingStatus::NotServing);
    }

    pub fn set(&self, service: &str, status: ServingStatus) {
        self.services
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(service.to_string(), status);
    }

    /// Mark everything, the process included, as not serving.
    ///
    /// What SIGTERM should do before the drain starts, so whatever is in
    /// front of this process stops sending work while the work already here
    /// finishes.
    pub fn set_all_not_serving(&self) {
        let mut services = self.services.lock().unwrap_or_else(|e| e.into_inner());
        for status in services.values_mut() {
            *status = ServingStatus::NotServing;
        }
    }

    /// What this registry would answer. An unregistered name is
    /// `ServiceUnknown`, which is what the spec asks for and what tells a
    /// probe it is checking the wrong thing.
    pub fn status(&self, service: &str) -> ServingStatus {
        self.services
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(service)
            .copied()
            .unwrap_or(ServingStatus::ServiceUnknown)
    }

    /// The `Check` handler, ready for `router.post(health::CHECK, ...)`.
    pub fn handler(
        &self,
    ) -> impl Fn(ToxiRequest) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
           + Clone
           + Send
           + Sync
           + 'static {
        let registry = self.clone();
        super::unary(move |req: HealthCheckRequest| {
            let registry = registry.clone();
            async move {
                let status = registry.status(&req.service);
                if status == ServingStatus::ServiceUnknown {
                    return Err(crate::error::Error::NotFound(format!(
                        "unknown service {:?}",
                        req.service
                    )));
                }
                crate::error::Result::Ok(HealthCheckResponse {
                    status: status as i32,
                })
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_process_serves_before_anything_registers() {
        let r = HealthRegistry::new();
        assert_eq!(r.status(""), ServingStatus::Serving);
        assert_eq!(r.status("shop.Catalog"), ServingStatus::ServiceUnknown);
    }

    #[test]
    fn a_drain_turns_everything_off_including_the_process() {
        let r = HealthRegistry::new();
        r.set_serving("shop.Catalog");
        assert!(r.status("shop.Catalog").is_serving());
        r.set_all_not_serving();
        assert_eq!(r.status("shop.Catalog"), ServingStatus::NotServing);
        assert_eq!(r.status(""), ServingStatus::NotServing);
    }

    #[tokio::test]
    async fn check_answers_over_the_wire() {
        use crate::grpc::{code, encode_frame};
        use http_body_util::BodyExt;

        let r = HealthRegistry::new();
        r.set_serving("shop.Catalog");
        let handler = r.handler();

        let body = encode_frame(&HealthCheckRequest {
            service: "shop.Catalog".into(),
        });
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri(CHECK)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(crate::types::Body::Full(Some(body)))
            .unwrap();

        let res = handler(req).await.unwrap();
        let collected = res.into_inner().into_body().collect().await.unwrap();
        let trailers = collected.trailers().cloned().unwrap();
        assert_eq!(trailers.get("grpc-status").unwrap(), "0");
        let reply: HealthCheckResponse = super::super::decode_frame(&collected.to_bytes()).unwrap();
        assert_eq!(reply.status, ServingStatus::Serving as i32);

        // An unregistered name is NOT_FOUND, not a lie about being healthy.
        let body = encode_frame(&HealthCheckRequest {
            service: "shop.Nope".into(),
        });
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri(CHECK)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(crate::types::Body::Full(Some(body)))
            .unwrap();
        let res = handler(req).await.unwrap();
        let trailers = res
            .into_inner()
            .into_body()
            .collect()
            .await
            .unwrap()
            .trailers()
            .cloned()
            .unwrap();
        assert_eq!(
            trailers.get("grpc-status").unwrap(),
            code::NOT_FOUND.to_string().as_str()
        );
    }
}
