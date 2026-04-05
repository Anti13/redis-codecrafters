#![allow(unused_imports)]
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    ops::ControlFlow,
    thread,
};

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
    match line.starts_with("ECHO") {
        true => {
            let len = line.len() - 5;
            let substring: String = line.chars().skip(5).collect();

            let result = format!("${}{}", len, substring);
            stream.write_all(result.as_bytes()).unwrap();
        }
        false => {
            const PONG_RESPONSE: &str = "+PONG\r\n";
            stream.write_all(PONG_RESPONSE.as_bytes()).unwrap();
        }
    }
}
