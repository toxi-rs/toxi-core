//! The smallest Toxi application there is.
//!
//! ```text
//! cargo run --example hello
//! curl http://127.0.0.1:8080
//! ```

use toxi_core::{Response, Result, Router, Server};

async fn hello() -> Result<Response> {
    Ok(Response::html("<h1>Hello from Toxi</h1>"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut router = Router::new();
    router.get("/", hello);

    // A port is an address. So is "0.0.0.0:8080", ("127.0.0.1", 8080), or a
    // SocketAddr if you already have one. Drop the argument and use `.run()`
    // to take the address from toxi.toml and the environment instead.
    Server::new(router).listen(8080).await
}
