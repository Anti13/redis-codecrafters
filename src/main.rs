#![allow(unused_imports)]
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    ops::ControlFlow,
    thread,
};

mod parser;
use parser::{Parser, RespFrame};

fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        thread::spawn(|| handle_stream(stream));
    }
}

fn handle_stream(stream: Result<TcpStream, std::io::Error>) {
    match stream {
        Ok(stream) => {
            handle_connection(stream);
        }
        Err(e) => {
            println!("error: {}", e);
        }
    }
}

fn handle_connection(mut stream: TcpStream) {
    loop {
        match read_line(&stream) {
            Some(line) => {
                handle_response(&mut stream, line.as_str());
            }
            _ => break,
        }

        //handle_response(&mut stream, response);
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

fn handle_response(stream: &mut TcpStream, line: &str) {
    parse_command(stream, line);
}

fn parse_command(stream: &mut TcpStream, line: &str) {
    get_response(stream, line);
}

fn get_response(stream: &mut TcpStream, line: &str) {
    let mut parser = Parser::new(line.as_bytes());

    let parse_result = parser.parse();

    handle_array(stream, parse_result);
}

fn handle_array(stream: &mut TcpStream, parse_result: Option<RespFrame>) {
    if let Some(RespFrame::Array(elements)) = parse_result {
        match elements.as_slice() {
            [RespFrame::BulkString(cmd), RespFrame::BulkString(args)] => {
                let command = String::from_utf8_lossy(cmd).to_uppercase();
                let argument = String::from_utf8_lossy(args).to_uppercase();

                if command == "ECHO" {
                    let response = format!("${}{}{}\r\n", argument.len(), "\r\n", argument);
                    stream.write_all(response.as_bytes()).unwrap();
                }
            }
            [RespFrame::BulkString(cmd)] => {
                let command = String::from_utf8_lossy(cmd).to_uppercase();

                if command == "PING" {
                    const PONG_RESPONSE: &str = "+PONG\r\n";
                    stream.write_all(PONG_RESPONSE.as_bytes()).unwrap();
                }
            }
            _ => {
                stream.write_all(b"-ERR unknown command\r\n").unwrap();
            }
        }
    }
}
