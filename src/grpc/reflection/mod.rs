//! `grpc.reflection.v1.ServerReflection`, the service that lets a client
//! call this one without being handed the `.proto` first.
//!
//! It is what makes `grpcurl` work against a server, and what a gateway or
//! a proxy uses to learn the method set. Feed it a `FileDescriptorSet`,
//! which is what `protoc` writes with `--descriptor_set_out`:
//!
//! ```sh
//! protoc --include_imports --descriptor_set_out=shop.pb shop.proto
//! ```
//!
//! This one stays `ignore` on purpose: it needs a `shop.pb` that only
//! `protoc` can write, so there is nothing for the build to compile it
//! against.
//!
//! ```rust,ignore
//! let reflection = ServerReflection::from_descriptor_set(include_bytes!("../shop.pb"))?;
//! router.post(reflection::INFO, reflection.handler());
//! router.post(reflection::INFO_V1ALPHA, reflection.handler());
//! ```
//!
//! `--include_imports` matters: a descriptor set without it names imports
//! that are not in the file, and a client cannot resolve a field whose
//! type lives in one of them.

mod index;
mod messages;

use std::sync::Arc;

use futures_util::Stream;

use index::Index;
pub use messages::{
    ErrorResponse, ExtensionNumberResponse, ExtensionRequest, FileDescriptorResponse,
    ListServiceResponse, MessageRequest, MessageResponse, ServerReflectionRequest,
    ServerReflectionResponse, ServiceResponse,
};

use super::frames::GrpcStream;
use super::{code, GrpcContext};
use crate::error::Result;
use crate::types::{ToxiRequest, ToxiResponse};

/// The method path.
pub const INFO: &str = "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo";

/// The same method under the older package name, which is the one a lot of
/// clients still try first.
pub const INFO_V1ALPHA: &str =
    "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo";

/// What this server will tell a client about itself.
///
/// Cheap to clone: clones share one index.
#[derive(Clone)]
pub struct ServerReflection {
    index: Arc<Index>,
}

impl ServerReflection {
    /// Read a serialized `FileDescriptorSet`.
    pub fn from_descriptor_set(bytes: &[u8]) -> Result<Self> {
        Ok(Self {
            index: Arc::new(Index::build(bytes)?),
        })
    }

    /// The fully qualified service names in the set.
    pub fn services(&self) -> Vec<String> {
        self.index.services().to_vec()
    }

    /// The handler, ready for `router.post(reflection::INFO, ...)`.
    ///
    /// Register it at [`INFO_V1ALPHA`] as well. The two packages carry the
    /// same messages on the wire, and which one a client asks for depends
    /// on how old it is.
    pub fn handler(
        &self,
    ) -> impl Fn(ToxiRequest) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ToxiResponse>> + Send>>
           + Clone
           + Send
           + Sync
           + 'static {
        let index = self.index.clone();
        super::bidi_stream(
            move |_ctx: GrpcContext, requests: GrpcStream<ServerReflectionRequest>| {
                replies(requests, index.clone())
            },
        )
    }
}

fn replies(
    requests: GrpcStream<ServerReflectionRequest>,
    index: Arc<Index>,
) -> impl Stream<Item = Result<ServerReflectionResponse>> + Send + 'static {
    futures_util::stream::unfold(
        (requests, index),
        |(mut requests, index)| async move {
            let item = requests.next().await?;
            let reply = item.map(|req| answer(&index, req));
            Some((reply, (requests, index)))
        },
    )
}

fn answer(index: &Index, request: ServerReflectionRequest) -> ServerReflectionResponse {
    let response = match &request.message_request {
        Some(MessageRequest::ListServices(_)) => {
            MessageResponse::ListServicesResponse(ListServiceResponse {
                service: index
                    .services()
                    .iter()
                    .map(|name| ServiceResponse { name: name.clone() })
                    .collect(),
            })
        }
        Some(MessageRequest::FileByFilename(name)) => match index.file_and_deps(name) {
            Some(files) => MessageResponse::FileDescriptorResponse(FileDescriptorResponse {
                file_descriptor_proto: files,
            }),
            None => not_found(format!("no file named {name}")),
        },
        Some(MessageRequest::FileContainingSymbol(symbol)) => {
            match index
                .file_of_symbol(symbol)
                .and_then(|file| index.file_and_deps(file))
            {
                Some(files) => MessageResponse::FileDescriptorResponse(FileDescriptorResponse {
                    file_descriptor_proto: files,
                }),
                None => not_found(format!("no symbol named {symbol}")),
            }
        }
        // Extensions need the whole descriptor pool, not the index this
        // keeps. A client that asks is told so rather than given nothing.
        Some(MessageRequest::FileContainingExtension(_))
        | Some(MessageRequest::AllExtensionNumbersOfType(_)) => {
            MessageResponse::ErrorResponse(ErrorResponse {
                error_code: code::UNIMPLEMENTED as i32,
                error_message: "extensions are not reflected".into(),
            })
        }
        None => not_found("empty reflection request".into()),
    };

    ServerReflectionResponse {
        valid_host: request.host.clone(),
        original_request: Some(request),
        message_response: Some(response),
    }
}

fn not_found(message: String) -> MessageResponse {
    MessageResponse::ErrorResponse(ErrorResponse {
        error_code: code::NOT_FOUND as i32,
        error_message: message,
    })
}
