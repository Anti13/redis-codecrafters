use crate::parser::{Parser, RespFrame};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
#[derive(Clone)]
enum RedisValue {
    Text(String),
    List(Vec<String>),
}

#[derive(Clone)]
pub struct Entry {
    data: RedisValue,
    expires: Option<Instant>,
}
impl Entry {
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

    pub async fn handle_connection(&self, mut stream: TcpStream) {
        let mut buffer = [0; 512];
        loop {
            match stream.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => {
                    let mut parser = Parser::new(&buffer[..n]);
                    while let Some(frame) = parser.parse() {
                        self.execute_command(&mut stream, frame).await;
                    }
                }
                Err(_) => break,
            }
        }
    }

    async fn execute_command(&self, stream: &mut TcpStream, frame: RespFrame) {
        if let RespFrame::Array(elements) = frame {
            let command = if let Some(RespFrame::BulkString(cmd_bytes)) = elements.get(0) {
                String::from_utf8_lossy(cmd_bytes).to_uppercase()
            } else {
                return;
            };

            match command.as_str() {
                "SET" => self.handle_set(stream, elements).await,
                "GET" => {
                    if let Some(RespFrame::BulkString(key)) = elements.get(1) {
                        self.handle_get(stream, key).await;
                    }
                }
                "RPUSH" => self.handle_rpush(stream, elements).await,
                "ECHO" => {
                    if let Some(RespFrame::BulkString(msg)) = elements.get(1) {
                        self.handle_echo(stream, msg).await;
                    }
                }
                "PING" => self.handle_ping(stream).await,
                "CONFIG" => {
                    let _ = stream.write_all(b"*0\r\n").await;
                }
                _ => {
                    let _ = stream.write_all(b"-ERR unknown command\r\n").await;
                }
            }
        }
    }

    async fn handle_set(&self, stream: &mut TcpStream, elments: Vec<RespFrame>) {
        let mut args = elments.into_iter().skip(1);

        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return;
        };
        let Some(RespFrame::BulkString(value_bytes)) = args.next() else {
            return;
        };

        let key = self.from_bytes_to_string(&key_bytes);
        let value = self.from_bytes_to_string(&value_bytes);

        let mut expiration: Option<u64> = None;
        if let Err(e) = self.parse_expiration(&mut args, &mut expiration) {
            let _ = stream.write_all(e.as_bytes()).await;
            return;
        }

        // Lock scope: MutexGuard must be dropped before the final write_all.await
        {
            let mut db = self.database.lock().unwrap();
            db.insert(
                key,
                Entry {
                    data: RedisValue::Text(value),
                    expires: expiration.map(|dur| Instant::now() + Duration::from_millis(dur)),
                },
            );
        }

        let _ = stream.write_all(b"+OK\r\n").await;
    }

    async fn handle_rpush(&self, stream: &mut TcpStream, elments: Vec<RespFrame>) {
        let mut args = elments.into_iter().skip(1);
        let mut vec = Vec::new();
        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return;
        };
        while let Some(RespFrame::BulkString(value_bytes)) = args.next() {
            let value = self.from_bytes_to_string(&value_bytes);
            vec.push(value);
        }

        let key = self.from_bytes_to_string(&key_bytes);
        let mut items = 0;
        let extend_items = vec.len();

        let _ = {
            let mut db = self.database.lock().unwrap();
            match db.get_mut(&key) {
                Some(entry) => {
                    if let RedisValue::List(list) = &mut entry.data {
                        items = list.len();
                        list.extend(vec);
                    }
                }
                None => {
                    db.insert(
                        key,
                        Entry {
                            data: RedisValue::List(vec),
                            expires: None,
                        },
                    );
                }
            }
        };
        let result = format!(":+{}\r\n", items + extend_items);
        let _ = stream.write_all(result.as_bytes()).await;
    }

    fn parse_expiration(
        &self,
        args: &mut impl Iterator<Item = RespFrame>,
        expiration: &mut Option<u64>,
    ) -> Result<(), String> {
        let Some(RespFrame::BulkString(flag_bytes)) = args.next() else {
            return Ok(());
        };

        let flag = self.from_bytes_to_string(&flag_bytes).to_uppercase();
        let multiplier = match flag.as_str() {
            "EX" => 1000,
            "PX" => 1,
            _ => return Err("-ERR syntax error\r\n".to_string()),
        };

        let Some(RespFrame::BulkString(val_bytes)) = args.next() else {
            return Err("-ERR syntax error\r\n".to_string());
        };

        let val = String::from_utf8_lossy(&val_bytes)
            .parse::<u64>()
            .map_err(|_| "-ERR value is not an integer or out of range\r\n".to_string())?;

        *expiration = Some(val * multiplier);
        Ok(())
    }

    async fn handle_get(&self, stream: &mut TcpStream, key: &[u8]) {
        let k = self.from_bytes_to_string(key);

        // Critical: Scoped block to ensure MutexGuard is dropped before .await
        let result = {
            let mut db = self.database.lock().unwrap();
            match db.get(&k) {
                Some(entry) => {
                    if entry.is_expired() {
                        db.remove(&k);
                        None
                    } else {
                        Some(entry.data.clone())
                    }
                }
                None => None,
            }
        };

        match result {
            Some(RedisValue::Text(value)) => self.send_bulk_string(stream, &value).await,
            Some(RedisValue::List(_)) => {
                let _ = stream
                    .write_all(
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
                    )
                    .await;
            }
            None => self.send_nil(stream).await,
        }
    }

    async fn handle_echo(&self, stream: &mut TcpStream, msg: &[u8]) {
        let m = String::from_utf8_lossy(msg);
        let _ = stream
            .write_all(format!("${}\r\n{}\r\n", m.len(), m).as_bytes())
            .await;
    }

    async fn handle_ping(&self, stream: &mut TcpStream) {
        let _ = stream.write_all(b"+PONG\r\n").await;
    }

    fn from_bytes_to_string(&self, bytes: &[u8]) -> String {
        String::from_utf8_lossy(&bytes).to_string()
    }

    async fn send_nil(&self, stream: &mut TcpStream) {
        let _ = stream.write_all(b"$-1\r\n").await;
    }

    async fn send_bulk_string(&self, stream: &mut TcpStream, data: &str) {
        let response = format!("${}\r\n{}\r\n", data.len(), data);
        let _ = stream.write_all(response.as_bytes()).await;
    }
}
