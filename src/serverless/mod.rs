//! Running a router as a function rather than a server.
//!
//! Nothing here is compiled unless asked for. `lambda` is the AWS Lambda
//! custom runtime, `serverless` is the Vercel Functions adapter in `vercel`. A default build is a
//! long-running server and carries neither.
//!
//! `docs/lambda.md` and `docs/vercel.md` have the details for each.

#[cfg(feature = "lambda")]
mod client;
#[cfg(feature = "lambda")]
pub mod event;
#[cfg(feature = "lambda")]
mod lambda;
#[cfg(feature = "lambda")]
pub use lambda::*;

#[cfg(all(feature = "serverless", unix))]
pub mod vercel;

#[cfg(all(test, feature = "lambda"))]
mod tests;
