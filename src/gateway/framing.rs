use std::io::{self, BufRead, Write};

pub const MAX_REQUEST_BYTES: usize = 140 * 1024;
pub const MAX_RESPONSE_LINE_BYTES: usize = 48 * 1024;

pub fn read_line(
    reader: &mut impl BufRead,
    buffer: &mut Vec<u8>,
    limit: usize,
) -> io::Result<bool> {
    buffer.clear();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return if buffer.is_empty() {
                Ok(false)
            } else {
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unterminated protocol line",
                ))
            };
        }
        if let Some(end) = available.iter().position(|&byte| byte == b'\n') {
            if buffer.len() + end > limit {
                return Err(line_too_long(limit));
            }
            buffer.extend_from_slice(&available[..end]);
            reader.consume(end + 1);
            if buffer.last() == Some(&b'\r') {
                buffer.pop();
            }
            return Ok(true);
        }
        let size = available.len();
        if buffer.len() + size > limit {
            return Err(line_too_long(limit));
        }
        buffer.extend_from_slice(available);
        reader.consume(size);
    }
}

fn line_too_long(limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("protocol line exceeds {limit} bytes"),
    )
}

pub fn write_fields(writer: &mut impl Write, columns: &[&str]) -> io::Result<()> {
    for (index, column) in columns.iter().enumerate() {
        if index != 0 {
            writer.write_all(b"\t")?;
        }
        writer.write_all(column.as_bytes())?;
    }
    writer.write_all(b"\n")
}
