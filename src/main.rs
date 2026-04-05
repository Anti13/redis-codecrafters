#![allow(unused_imports)]
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    ops::ControlFlow,
    thread,
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let response = "+PONG\r\n";

    for stream in listener.incoming() {
        thread::spawn(|| handle_stream(response, stream));
    }
}

fn handle_stream(response: &str, stream: Result<TcpStream, std::io::Error>) {
    match stream {
        Ok(mut stream) => {
            handle_client(response, stream);
        }
        Err(e) => {
            println!("error: {}", e);
        }
    }
}

fn handle_client(response: &str, mut stream: TcpStream) {
    loop {
        if let ControlFlow::Break(_) = read(&stream) {
            break;
        }

        handle_connection(&mut stream, response);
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
