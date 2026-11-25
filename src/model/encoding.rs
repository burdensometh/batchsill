const HEX_ALPHABET: &[u8; 16] = b"0123456789abcdef";

pub fn hex(data: &[u8]) -> String {
    let mut output = String::with_capacity(data.len().saturating_mul(2));
    for &byte in data {
        output.push(char::from(HEX_ALPHABET[usize::from(byte >> 4)]));
        output.push(char::from(HEX_ALPHABET[usize::from(byte & 0x0f)]));
    }
    output
}

pub fn unhex(input: &str, limit: usize) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err("expected an even number of hexadecimal digits".into());
    }
    if bytes.len() / 2 > limit {
        return Err(format!("hexadecimal field exceeds {limit} decoded bytes"));
    }
    let mut output = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let high = digit(pair[0]).ok_or("expected hexadecimal field")?;
        let low = digit(pair[1]).ok_or("expected hexadecimal field")?;
        output.push((high << 4) | low);
    }
    Ok(output)
}

fn digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
