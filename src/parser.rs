#[derive(Debug)]
pub enum RespFrame {
    Array(Vec<RespFrame>),
    BulkString(Vec<u8>),
    Error(String),
}

pub struct Parser<'a> {
    buffer: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    pub fn new(buffer: &'a [u8]) -> Self {
        Self {
            pos: 0,
            buffer: buffer,
        }
    }

    pub fn parse(&mut self) -> Option<RespFrame> {
        let prefix = *self.buffer.get(self.pos)?;

        match prefix {
            b'*' => self.parse_array(),
            b'$' => self.parse_bulk_string(),
            _ => Some(RespFrame::Error("Error parsing Resp".to_string())),
        }
    }
    fn parse_array(&mut self) -> Option<RespFrame> {
        self.pos += 1;
        let line = self.read_line()?;
        let array_length = std::str::from_utf8(line).ok()?.parse::<usize>().ok()?;

        let mut elements = Vec::with_capacity(array_length);

        for _ in 0..array_length {
            elements.push(self.parse()?);
        }

        Some(RespFrame::Array(elements))
    }

    fn parse_bulk_string(&mut self) -> Option<RespFrame> {
        self.pos += 1;
        let line = self.read_line()?;
        let string_length = std::str::from_utf8(line).ok()?.parse::<usize>().ok()?;

        let result = &self.buffer[self.pos..self.pos + string_length];
        self.pos += string_length;

        if &self.buffer[self.pos..self.pos + 2] != b"\r\n" {
            return None;
        }

        self.pos += 2;
        Some(RespFrame::BulkString(result.to_vec()))
    }

    fn read_line(&mut self) -> Option<&'a [u8]> {
        let start = self.pos;
        while self.pos + 1 < self.buffer.len() {
            if self.buffer[self.pos] == b'\r' && self.buffer[self.pos + 1] == b'\n' {
                let result = &self.buffer[start..self.pos];
                self.pos += 2;
                return Some(result);
            }
            self.pos += 1;
        }

        None
    }
}
