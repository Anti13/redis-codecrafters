mod parser;
mod redis_server;

use std::net::TcpListener;
use std::sync::Arc;
use std::thread;

use redis_server::RedisServer;

fn main() {
    println!("Redis server listening on 127.0.0.1:6379");

    let listener = TcpListener::bind("127.0.0.1:6379").expect("Failed to bind to port");

    // Create the server once. Arc allows it to be shared safely.
    let server = Arc::new(RedisServer::new());

    for stream in listener.incoming() {
        match stream {
            Ok(s) => {
                let server_clone = Arc::clone(&server);

                thread::spawn(move || {
                    server_clone.handle_connection(s);
                });
            }
            Err(e) => {
                println!("Connection failed: {}", e);
            }
        }
    }
}
