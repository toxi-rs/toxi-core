//! The WebSocket upgrade handshake.

use super::FromRequest;
use crate::error::{Error, Result};
use crate::types::{ToxiRequest, ToxiResponse as Response};

/// Extractor for WebSocket upgrade requests
///
/// # Example
/// ```rust
/// use toxi_core::{Response, Result, WebSocketUpgrade};
///
/// async fn ws_handler(ws: WebSocketUpgrade) -> Result<Response> {
///     Ok(ws.on_upgrade(|_socket, _extensions| async move {
///         // talk to the client here
///     }))
/// }
/// ```
pub struct WebSocketUpgrade {
    pub key: String,
    pub on_upgrade: Option<hyper::upgrade::OnUpgrade>,
    pub extensions: http::Extensions,
}

impl WebSocketUpgrade {
    /// Create the required 101 Switching Protocols response for the upgrade
    pub fn response(&self) -> Response {
        use sha1::{Sha1, Digest};
        use base64::{Engine as _, engine::general_purpose};
        
        let mut hasher = Sha1::new();
        hasher.update(self.key.as_bytes());
        hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        let accept = general_purpose::STANDARD.encode(hasher.finalize());

        let res = http::Response::builder()
            .status(http::StatusCode::SWITCHING_PROTOCOLS)
            .header(http::header::UPGRADE, "websocket")
            .header(http::header::CONNECTION, "upgrade")
            .header(http::header::SEC_WEBSOCKET_ACCEPT, accept)
            .body(crate::types::Body::empty())
            .unwrap();
            
        Response::new(res)
    }

    /// Perform the upgrade and call the handler with the socket and captured extensions
    pub fn on_upgrade<F, Fut>(self, callback: F) -> Response
    where
        F: FnOnce(hyper::upgrade::Upgraded, http::Extensions) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let response = self.response();
        if let Some(on_upgrade) = self.on_upgrade {
            let extensions = self.extensions;
            tokio::spawn(async move {
                match on_upgrade.await {
                    Ok(upgraded) => {
                        callback(upgraded, extensions).await;
                    }
                    Err(e) => {
                        log::debug!("WebSocket upgrade failed: {e}");
                    }
                }
            });
        }
        response
    }
}

impl FromRequest for WebSocketUpgrade {
    async fn from_request(req: &mut ToxiRequest) -> Result<Self> {
        let (upgrade, key) = {
            let headers = req.headers();
            let upgrade = headers.get(http::header::UPGRADE).and_then(|h| h.to_str().ok()).map(|s| s.to_string());
            let key = headers.get(http::header::SEC_WEBSOCKET_KEY).and_then(|h| h.to_str().ok()).map(|s| s.to_string());
            (upgrade, key)
        };

        // RFC 6455 makes the token case-insensitive, and real clients send
        // "WebSocket".
        let is_websocket = upgrade
            .as_deref()
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("websocket"));

        if let (true, Some(key)) = (is_websocket, key) {
            let on_upgrade = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>();
            let extensions = req.extensions().clone();

            Ok(WebSocketUpgrade {
                key,
                on_upgrade,
                extensions,
            })
        } else {
            Err(Error::BadRequest("Expected WebSocket upgrade".to_string()))
        }
    }

    #[cfg(feature = "openapi")]
    fn input() -> crate::router::describe::Input {
        crate::router::describe::Input::WebSocket
    }
}

