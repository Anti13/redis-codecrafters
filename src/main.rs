mod parser;
mod redis_server;

use redis_server::RedisServer;
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    println!("Redis server listening on 127.0.0.1:6379");

    let listener = TcpListener::bind("127.0.0.1:6379")
        .await
        .expect("Failed to bind to port");

    let server = Arc::new(RedisServer::new());

    loop {
        match listener.accept().await {
            Ok((s, _)) => {
                let server_clone = Arc::clone(&server);

                tokio::spawn(async move {
                    server_clone.handle_connection(s).await;
                });
            }
            Err(e) => {
                println!("Connection failed: {}", e);
            }
        }
    }
}
