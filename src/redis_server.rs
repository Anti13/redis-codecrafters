use crate::parser::{Parser, RespFrame};
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
#[derive(Clone)]
enum RedisValue {
    Text(String),
    List(VecDeque<String>),
}

#[derive(Clone, PartialEq)]
enum PushOperation {
    Append,
    Prepend,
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
                "LPOP" => {
                    if let Some(RespFrame::BulkString(key)) = elements.get(1) {
                        self.handle_lpop(stream, elements).await;
                    }
                }
                "LLEN" => {
                    if let Some(RespFrame::BulkString(key)) = elements.get(1) {
                        self.handle_llen(stream, key).await;
                    }
                }
                "RPUSH" => {
                    self.handle_push(stream, elements, PushOperation::Append)
                        .await
                }
                "LPUSH" => {
                    self.handle_push(stream, elements, PushOperation::Prepend)
                        .await
                }
                "LRANGE" => self.handle_lrange(stream, elements).await,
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
        let (key, value, expiration) = match self.parse_set_arguments(stream, elments).await {
            Some(value) => value,
            None => return,
        };

        self.save_set(key, value, expiration).await;

        let _ = stream.write_all(b"+OK\r\n").await;
    }

    async fn parse_set_arguments(
        &self,
        stream: &mut TcpStream,
        elments: Vec<RespFrame>,
    ) -> Option<(String, String, Option<u64>)> {
        let mut args = elments.into_iter().skip(1);
        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return None;
        };
        let Some(RespFrame::BulkString(value_bytes)) = args.next() else {
            return None;
        };
        let key = self.from_bytes_to_string(&key_bytes);
        let value = self.from_bytes_to_string(&value_bytes);
        let mut expiration: Option<u64> = None;
        if let Err(e) = self.parse_expiration(&mut args, &mut expiration) {
            let _ = stream.write_all(e.as_bytes()).await;
            return None;
        }
        Some((key, value, expiration))
    }

    async fn save_set(&self, key: String, value: String, expiration: Option<u64>) {
        let mut db = self.database.lock().await;
        db.insert(
            key,
            Entry {
                data: RedisValue::Text(value),
                expires: expiration.map(|dur| Instant::now() + Duration::from_millis(dur)),
            },
        );
    }

    async fn handle_push(
        &self,
        stream: &mut TcpStream,
        elements: Vec<RespFrame>,
        operation: PushOperation,
    ) {
        let args = elements.into_iter().skip(1);
        let mut vec = VecDeque::new();

        let key = match self.populate_rpush_arguments(args, &mut vec) {
            Some(value) => value,
            None => return,
        };

        let mut existing_item_count = 0;
        let new_item_count = vec.len();

        self.save_push_list(vec, key, &mut existing_item_count, operation)
            .await;

        self.save_push(stream, existing_item_count, new_item_count)
            .await;
    }

    fn populate_rpush_arguments(
        &self,
        mut args: std::iter::Skip<std::vec::IntoIter<RespFrame>>,
        vec: &mut VecDeque<String>,
    ) -> Option<String> {
        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return None;
        };
        let key = self.from_bytes_to_string(&key_bytes);
        while let Some(RespFrame::BulkString(value_bytes)) = args.next() {
            let value = self.from_bytes_to_string(&value_bytes);
            vec.push_back(value);
        }
        Some(key)
    }

    async fn save_push_list(
        &self,
        mut new_vector: VecDeque<String>,
        key: String,
        existing_item_count: &mut usize,
        operation: PushOperation,
    ) {
        let _ = {
            let mut db = self.database.lock().await;
            match db.get_mut(&key) {
                Some(entry) => {
                    if let RedisValue::List(existing_vector) = &mut entry.data {
                        if operation == PushOperation::Append {
                            *existing_item_count = existing_vector.len();
                            existing_vector.extend(new_vector);
                        } else {
                            new_vector.make_contiguous().reverse();
                            *existing_item_count = existing_vector.len();
                            new_vector.append(&mut std::mem::take(existing_vector));
                            *existing_vector = new_vector;
                        }
                    }
                }
                None => {
                    if operation == PushOperation::Prepend {
                        new_vector.make_contiguous().reverse();
                    }

                    db.insert(
                        key,
                        Entry {
                            data: RedisValue::List(new_vector),
                            expires: None,
                        },
                    );
                }
            }
        };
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

    async fn handle_get(&self, stream: &mut TcpStream, key_bytes: &[u8]) {
        let result = self.get_redis_value(key_bytes).await;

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

    async fn get_redis_value(&self, key_bytes: &[u8]) -> Option<RedisValue> {
        let key = self.from_bytes_to_string(key_bytes);
        let result = self.get_entry(key).await;
        result
    }

    async fn handle_llen(&self, stream: &mut TcpStream, key_bytes: &[u8]) {
        let result = self.get_redis_value(key_bytes).await;

        match result {
            Some(RedisValue::Text(_)) => {
                self.write_wrong_value_type(stream).await;
            }
            Some(RedisValue::List(list)) => {
                self.write_integer(stream, list.len() as i32).await;
            }
            None => {
                self.write_integer(stream, 0).await;
            }
        }
    }

    async fn lpop_from_list(
        &self,
        key: String,
        lpop_count: usize,
    ) -> Result<Option<Vec<String>>, ()> {
        let mut db = self.database.lock().await;

        if let Some(entry) = db.get_mut(&key) {
            if entry.is_expired() {
                db.remove(&key);
                return Ok(None);
            }
        } else {
            return Ok(None);
        }

        let (items, should_remove) = {
            let entry = db.get_mut(&key).ok_or(())?;
            match &mut entry.data {
                RedisValue::List(list) => {
                    let mut vec = Vec::new();
                    for _ in 0..lpop_count {
                        if let Some(item) = list.pop_front() {
                            vec.push(item);
                        } else {
                            break;
                        }
                    }
                    (vec, list.is_empty())
                }
                RedisValue::Text(_) => return Err(()),
            }
        };

        if should_remove {
            db.remove(&key);
        }

        if items.is_empty() {
            Ok(None)
        } else {
            Ok(Some(items))
        }
    }

    async fn handle_lpop(&self, stream: &mut TcpStream, elements: Vec<RespFrame>) {
        let mut args = elements.into_iter().skip(1);
        let mut lpop_count = 1;
        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return;
        };

        if let Some(RespFrame::BulkString(count_bytes)) = args.next() {
            let count = self.from_bytes_to_string(&count_bytes);
            lpop_count = count.parse::<usize>().unwrap();
        }

        let key = self.from_bytes_to_string(&key_bytes);

        let lpop_result = self.lpop_from_list(key, lpop_count).await;

        match lpop_result {
            Err(_) => {
                self.write_wrong_value_type(stream).await;
            }
            Ok(something) => match something {
                None => {
                    self.write_null_bulk_string(stream).await;
                }
                Some(vec) => {
                    if vec.len() == 1 {
                        self.write_string(stream, &vec[0]).await;
                    } else {
                        self.write_resp_array(stream, vec).await;
                    }
                }
            },
        }
    }

    async fn get_entry(&self, key: String) -> Option<RedisValue> {
        let result = {
            let mut db = self.database.lock().await;
            match db.get_mut(&key) {
                Some(entry) => {
                    if entry.is_expired() {
                        db.remove(&key);
                        None
                    } else {
                        Some(entry.data.clone())
                    }
                }
                None => None,
            }
        };
        result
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

    async fn handle_lrange(&self, stream: &mut TcpStream, elements: Vec<RespFrame>) {
        let args = elements.into_iter().skip(1);

        if let Some((key, start, stop)) = self.populate_lrange_arguments(args) {
            let db = self.database.lock().await;

            match db.get(&key) {
                Some(entry) => {
                    if let RedisValue::List(vector) = &entry.data {
                        let (start, mut stop) = self.remap_indexes(start, stop, vector.len());

                        if !self
                            .validate_lrange_parameters(stream, start, &mut stop, vector)
                            .await
                        {
                            return;
                        }

                        let result = self.prepare_lrange_response(start, stop, vector);
                        let _ = stream.write_all(result.as_bytes()).await;
                        return;
                    }
                }
                None => {
                    self.write_empty_array(stream).await;
                    return;
                }
            }
        }
    }

    async fn validate_lrange_parameters(
        &self,
        stream: &mut TcpStream,
        start: usize,
        stop: &mut usize,
        vector: &VecDeque<String>,
    ) -> bool {
        if vector.len() <= start {
            self.write_empty_array(stream).await;
            return false;
        }
        if *stop >= vector.len() {
            *stop = vector.len() - 1;
        }

        if start > *stop {
            self.write_empty_array(stream).await;
            return false;
        }
        true
    }

    fn remap_indexes(&self, start: i32, stop: i32, length: usize) -> (usize, usize) {
        (
            self.get_index(start as i32, length),
            self.get_index(stop as i32, length),
        )
    }

    fn get_index(&self, index: i32, length: usize) -> usize {
        if index >= 0 {
            index as usize
        } else {
            if index.abs() > length as i32 {
                return 0;
            }

            (length as i32 + index) as usize
        }
    }

    fn prepare_lrange_response(
        &self,
        start: usize,
        stop: usize,
        vector: &VecDeque<String>,
    ) -> String {
        let mut result = format!("*{}\r\n", stop - start + 1);

        for i in start..=stop {
            let item = &vector[i];
            result.push_str(&format!("${}\r\n{}\r\n", item.len(), item));
        }

        result
    }

    fn populate_lrange_arguments(
        &self,
        mut args: std::iter::Skip<std::vec::IntoIter<RespFrame>>,
    ) -> Option<(String, i32, i32)> {
        let Some(RespFrame::BulkString(key_bytes)) = args.next() else {
            return None;
        };
        let Some(RespFrame::BulkString(start_bytes)) = args.next() else {
            return None;
        };
        let Some(RespFrame::BulkString(stop_bytes)) = args.next() else {
            return None;
        };

        let key = self.from_bytes_to_string(&key_bytes);
        let start = self.from_bytes_to_string(&start_bytes);
        let stop = self.from_bytes_to_string(&stop_bytes);

        let start = start.parse::<i32>().unwrap();
        let stop = stop.parse::<i32>().unwrap();

        Some((key, start, stop))
    }

    async fn write_empty_array(&self, stream: &mut TcpStream) {
        let _ = stream.write_all(b"*0\r\n").await;
    }

    async fn write_integer(&self, stream: &mut TcpStream, number: i32) {
        let result = format!(":{}\r\n", number);
        let _ = stream.write_all(result.as_bytes()).await;
    }

    async fn write_resp_array(&self, stream: &mut TcpStream, vec: Vec<String>) {
        let mut result = format!("*{}\r\n", vec.len());

        for item in vec {
            let item_result = format!("${}\r\n{}\r\n", item.len(), item);

            result.push_str(&item_result);
        }

        let _ = stream.write_all(result.as_bytes()).await;
    }

    async fn write_string(&self, stream: &mut TcpStream, s: &String) {
        let result = format!("${}\r\n{}\r\n", s.len(), s);
        let _ = stream.write_all(result.as_bytes()).await;
    }

    async fn write_null_bulk_string(&self, stream: &mut TcpStream) {
        let _ = stream.write_all(b"$-1\r\n").await;
    }

    async fn save_push(
        &self,
        stream: &mut TcpStream,
        existing_item_count: usize,
        new_item_count: usize,
    ) {
        let result = format!(":{}\r\n", existing_item_count + new_item_count);
        let _ = stream.write_all(result.as_bytes()).await;
    }

    async fn write_wrong_value_type(&self, stream: &mut TcpStream) {
        let _ = stream
            .write_all(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
            .await;
    }
}
