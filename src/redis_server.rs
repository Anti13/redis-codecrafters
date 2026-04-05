use std::collections::HashMap;
use std::error::Error;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::parser::{Parser, RespFrame};

#[derive(Clone)]
struct Entry {
    data: String,
    expires: Option<Instant>,
}
impl Entry {
    // Helper to check expiration
    fn is_expired(&self) -> bool {
        self.expires.map_or(false, |exp| Instant::now() > exp)
    }
}

pub struct RedisServer {
    pub database: Arc<Mutex<HashMap<String, Entry>>>,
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
                [RespFrame::BulkString(cmd)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "SET" =>
                {
                    self.handle_set(stream, elements);
                }

                [RespFrame::BulkString(cmd), RespFrame::BulkString(key)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "GET" =>
                {
                    self.handle_get(stream, key);
                }

                [RespFrame::BulkString(cmd), RespFrame::BulkString(msg)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "ECHO" =>
                {
                    self.handle_echo(stream, msg);
                }

                [RespFrame::BulkString(cmd)]
                    if String::from_utf8_lossy(cmd).to_uppercase() == "PING" =>
                {
                    self.handle_ping(stream);
                }

                _ => {
                    let _ = stream.write_all(b"-ERR unknown command\r\n");
                }
            }
        }
    }

    fn handle_set(&self, stream: &mut TcpStream, elments: Vec<RespFrame>) {
        let mut args = elments.into_iter().skip(1);

        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return;
        };
        let Some(RespFrame::BulkString(value_bytes)) = args.next() else {
            return;
        };

        let k = self.from_bytes_to_string(&key_bytes);
        let v = self.from_bytes_to_string(&value_bytes);

        let mut expiration: Option<u64> = None;
        if let Err(e) = self.parse_expiration(&mut args, &mut expiration) {
            let _ = stream.write_all(e.as_bytes());
            return;
        }
        self.database.lock().unwrap().insert(
            k,
            Entry {
                data: v,
                expires: expiration.map(|dur| Instant::now() + Duration::from_millis(dur)),
            },
        );
        let _ = stream.write_all(b"+OK\r\n");
    }

    fn parse_expiration(
        &self,
        args: &mut impl Iterator<Item = RespFrame>, // Use generic for flexibility
        expiration: &mut Option<u64>,
    ) -> Result<(), String> {
        // 1. Check if there is even a flag (like EX or PX)
        let Some(RespFrame::BulkString(flag_bytes)) = args.next() else {
            return Ok(()); // No flag? No problem. Just exit successfully.
        };

        let flag = self.from_bytes_to_string(&flag_bytes).to_uppercase();

        // 2. Determine multiplier
        let multiplier = match flag.as_str() {
            "EX" => 1000,
            "PX" => 1,
            _ => return Err("-ERR syntax error\r\n".to_string()),
        };

        // 3. Check for the actual numeric value
        let Some(RespFrame::BulkString(val_bytes)) = args.next() else {
            return Err("-ERR syntax error\r\n".to_string());
        };

        // 4. Parse the number safely (no unwrap!)
        let val = String::from_utf8_lossy(&val_bytes)
            .parse::<u64>()
            .map_err(|_| "-ERR value is not an integer or out of range\r\n".to_string())?;

        // 5. Update the mutable reference
        *expiration = Some(val * multiplier);

        Ok(())
    }

    fn handle_get(&self, stream: &mut TcpStream, key: &[u8]) {
        let k = self.from_bytes_to_string(key);
        let mut db = self.database.lock().unwrap();

        let Some(entry) = db.get(&k) else {
            return self.send_nil(stream);
        };

        if entry.is_expired() {
            db.remove(&k);
            return self.send_nil(stream);
        }

        self.send_bulk_string(stream, &entry.data);
    }

    fn handle_echo(&self, stream: &mut TcpStream, msg: &[u8]) {
        let m = String::from_utf8_lossy(msg);
        let _ = stream.write_all(format!("${}\r\n{}\r\n", m.len(), m).as_bytes());
    }

    fn handle_ping(&self, stream: &mut TcpStream) {
        let _ = stream.write_all(b"+PONG\r\n");
    }

    fn from_bytes_to_string(&self, bytes: &[u8]) -> String {
        String::from_utf8_lossy(&bytes).to_string()
    }

    fn send_nil(&self, stream: &mut TcpStream) {
        let _ = stream.write_all(b"$-1\r\n");
    }

    fn send_bulk_string(&self, stream: &mut TcpStream, data: &str) {
        let response = format!("${}\r\n{}\r\n", data.len(), data);
        let _ = stream.write_all(response.as_bytes());
    }
}
