#![allow(unused_imports)]
use core::arch;
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    ops::ControlFlow,
    sync::{Arc, Mutex},
    thread,
};

mod parser;
use parser::{Parser, RespFrame};

fn main() {
    println!("Logs from your program will appear here!");
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    let database = Arc::new(Mutex::new(HashMap::<String, String>::new()));

    for stream in listener.incoming() {
        let database_clone = database.clone();
        thread::spawn(move || handle_stream(stream, &database_clone));
    }
}

fn handle_stream(
    stream: Result<TcpStream, std::io::Error>,
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    match stream {
        Ok(stream) => {
            handle_connection(stream, database);
        }
        Err(e) => {
            println!("error: {}", e);
        }
    }
}

fn handle_connection(mut stream: TcpStream, database: &Arc<Mutex<HashMap<String, String>>>) {
    let mut buffer = [0; 512]; // Create a byte buffer

    loop {
        // Read raw bytes into the buffer
        match stream.read(&mut buffer) {
            Ok(0) => break, // Connection closed
            Ok(n) => {
                // Pass ONLY the bytes we actually read to the response handler
                handle_response(&mut stream, &buffer[..n], database);
            }
            Err(_) => break,
        }
    }
}

fn read_line(stream: &TcpStream) -> Option<String> {
    let mut reader = BufReader::new(stream);
    let mut buffer = String::new();
    if reader.read_line(&mut buffer).is_err() {
        ()
    }
    Some(buffer)
}

fn handle_response(
    stream: &mut TcpStream,
    data: &[u8],
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    parse_command(stream, data, database);
}

fn parse_command(
    stream: &mut TcpStream,
    data: &[u8],
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    get_response(stream, data, database);
}

fn get_response(
    stream: &mut TcpStream,
    data: &[u8],
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    let mut parser = Parser::new(data);

    let parse_result = parser.parse();

    handle_array(stream, parse_result, database);
}

fn handle_array(
    stream: &mut TcpStream,
    parse_result: Option<RespFrame>,
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    if let Some(RespFrame::Array(elements)) = parse_result {
        match elements.as_slice() {
            [
                RespFrame::BulkString(cmd),
                RespFrame::BulkString(key),
                RespFrame::BulkString(value),
            ] => {
                handle_two_arguments(stream, cmd, key, value, database);
            }

            [RespFrame::BulkString(cmd), RespFrame::BulkString(args)] => {
                handle_one_argument(stream, cmd, args, database);
            }
            [RespFrame::BulkString(cmd)] => {
                handle_ping(stream, cmd);
            }
            _ => {
                stream.write_all(b"-ERR unknown command\r\n").unwrap();
            }
        }
    }
}

fn handle_one_argument(
    stream: &mut TcpStream,
    cmd: &Vec<u8>,
    arg: &Vec<u8>,
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    let command = String::from_utf8_lossy(cmd).to_uppercase();
    let argument = String::from_utf8_lossy(arg);

    if command == "ECHO" {
        let response = format!("${}{}{}\r\n", argument.len(), "\r\n", argument);
        stream.write_all(response.as_bytes()).unwrap();
    }

    if command == "GET" {
        let mutex = database.lock().unwrap();
        let data = mutex.get(&argument.to_string());

        match data {
            Some(data) => {
                let response = format!("${}\r\n{}\r\n", data.len(), data);
                stream.write_all(response.as_bytes()).unwrap();
            }
            None => {
                stream.write_all(b"$-1\r\n").unwrap();
            }
        }

        let response = format!("${}{}{}\r\n", argument.len(), "\r\n", argument);
        stream.write_all(response.as_bytes()).unwrap();
    }
}

fn handle_ping(stream: &mut TcpStream, cmd: &Vec<u8>) {
    let command = String::from_utf8_lossy(cmd).to_uppercase();

    if command == "PING" {
        const PONG_RESPONSE: &str = "+PONG\r\n";
        stream.write_all(PONG_RESPONSE.as_bytes()).unwrap();
    }
}

fn handle_two_arguments(
    stream: &mut TcpStream,
    cmd: &Vec<u8>,
    key: &Vec<u8>,
    value: &Vec<u8>,
    database: &Arc<Mutex<HashMap<String, String>>>,
) {
    let command = String::from_utf8_lossy(cmd).to_uppercase();
    let key = String::from_utf8_lossy(key).to_string();
    let value = String::from_utf8_lossy(value).to_string();

    if command == "SET" {
        database.lock().unwrap().insert(key, value);

        stream.write_all(b"+OK\r\n").unwrap();
    }
}

fn prepare_byte_response(data: &[u8]) -> String {
    let len = data.len();
    let text = String::from_utf8_lossy(data);

    format!("${}{}\r\n", len, text)
}
