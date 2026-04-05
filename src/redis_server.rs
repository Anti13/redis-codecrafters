// redis_server.rs
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

// Import your Parser and Frame from the other module
use crate::parser::{Parser, RespFrame};

pub struct RedisServer {
    // Shared state wrapped in Arc/Mutex for thread-safe access
    pub database: Arc<Mutex<HashMap<String, String>>>,
}

impl RedisServer {
    pub fn new() -> Self {
        Self {
            database: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn handle_connection(&self, mut stream: TcpStream) {
        let mut buffer = [0; 512];
        loop {
            match stream.read(&mut buffer) {
                Ok(0) => break, // Client disconnected
                Ok(n) => {
                    let mut parser = Parser::new(&buffer[..n]);
                    if let Some(frame) = parser.parse() {
                        self.execute_command(&mut stream, frame);
                    }
                }
                Err(_) => break,
            }
        }
    }

    fn execute_command(&self, stream: &mut TcpStream, frame: RespFrame) {
        if let RespFrame::Array(elements) = frame {
            match elements.as_slice() {
                // SET <key> <value>
                [
                    RespFrame::BulkString(cmd),
                    RespFrame::BulkString(key),
                    RespFrame::BulkString(val),
                ] if String::from_utf8_lossy(cmd).to_uppercase() == "SET" => {
                    let k = String::from_utf8_lossy(key).to_string();
                    let v = String::from_utf8_lossy(val).to_string();
                    self.database.lock().unwrap().insert(k, v);
                    let _ = stream.write_all(b"+OK\r\n");
                }

                // GET <key>
                [RespFrame::BulkString(cmd), RespFrame::BulkString(key)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "GET" =>
                {
                    let k = String::from_utf8_lossy(key).to_string();
                    let db = self.database.lock().unwrap();
                    match db.get(&k) {
                        Some(value) => {
                            let _ = stream
                                .write_all(format!("${}\r\n{}\r\n", value.len(), value).as_bytes());
                        }
                        None => {
                            let _ = stream.write_all(b"$-1\r\n");
                        }
                    }
                }

                // ECHO <msg>
                [RespFrame::BulkString(cmd), RespFrame::BulkString(msg)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "ECHO" =>
                {
                    let m = String::from_utf8_lossy(msg);
                    let _ = stream.write_all(format!("${}\r\n{}\r\n", m.len(), m).as_bytes());
                }

                // PING
                [RespFrame::BulkString(cmd)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "PING" =>
                {
                    let _ = stream.write_all(b"+PONG\r\n");
                }

                _ => {
                    let _ = stream.write_all(b"-ERR unknown command\r\n");
                }
            }
        }
    }
}
