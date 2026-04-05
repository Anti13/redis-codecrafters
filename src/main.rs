#![allow(unused_imports)]
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    ops::ControlFlow,
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let response = "+PONG\r\n";

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                println!("Accepted new connection");

                loop {
                    if let ControlFlow::Break(_) = read(&stream) {
                        break;
                    }

                    handle_connection(&mut stream, response);
                }
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn read(stream: &TcpStream) -> ControlFlow<()> {
    let mut reader = BufReader::new(stream);
    let mut buffer = String::new();
    if reader.read_line(&mut buffer).is_err() {
        return ControlFlow::Break(());
    }
    ControlFlow::Continue(())
}

fn handle_connection(stream: &mut TcpStream, response: &str) {
    stream.write_all(response.as_bytes()).unwrap();
}
