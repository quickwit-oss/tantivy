use std::io;

const CONTINUE_BIT: u8 = 128u8;

pub fn serialize(mut val: u64, buffer: &mut [u8]) -> usize {
    for (i, b) in buffer.iter_mut().enumerate() {
        let next_byte: u8 = (val & 127u64) as u8;
        val >>= 7;
        if val == 0u64 {
            *b = next_byte;
            return i + 1;
        } else {
            *b = next_byte | CONTINUE_BIT;
        }
    }
    10 //< actually unreachable
}

pub fn serialize_into_vec(val: u64, buffer: &mut Vec<u8>) {
    let mut buf = [0u8; 10];
    let num_bytes = serialize(val, &mut buf[..]);
    buffer.extend_from_slice(&buf[..num_bytes]);
}

// super slow but we don't care
pub fn deserialize_read(buf: &[u8]) -> (usize, u64) {
    let mut result = 0u64;
    let mut shift = 0u64;
    let mut consumed = 0;

    for &b in buf {
        consumed += 1;
        result |= u64::from(b % 128u8) << shift;
        if b < CONTINUE_BIT {
            break;
        }
        shift += 7;
    }
    (consumed, result)
}

/// Advances past `remaining` VInts by counting terminating bytes (high bit clear).
pub(crate) fn skip_vints(data: &[u8], mut remaining: usize) -> io::Result<usize> {
    let mut pos = 0usize;
    while remaining >= 8 && pos + 8 <= data.len() {
        let word = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
        remaining -= (!word & 0x8080_8080_8080_8080).count_ones() as usize;
        pos += 8;
    }
    while remaining > 0 {
        let Some(&b) = data.get(pos) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Reach end of buffer while skipping VInts",
            ));
        };
        pos += 1;
        if b < CONTINUE_BIT {
            remaining -= 1;
        }
    }
    Ok(pos)
}

#[cfg(test)]
mod tests {
    use super::{deserialize_read, serialize, serialize_into_vec, skip_vints};

    fn aux_test_int(val: u64, expect_len: usize) {
        let mut buffer = [0u8; 14];
        assert_eq!(serialize(val, &mut buffer[..]), expect_len);
        assert_eq!(deserialize_read(&buffer), (expect_len, val));
    }

    #[test]
    fn test_vint() {
        aux_test_int(0u64, 1);
        aux_test_int(17u64, 1);
        aux_test_int(127u64, 1);
        aux_test_int(128u64, 2);
        aux_test_int(123423418u64, 4);
        for i in 1..63 {
            let power_of_two = 1u64 << i;
            aux_test_int(power_of_two + 1, (i / 7) + 1);
            aux_test_int(power_of_two, (i / 7) + 1);
            aux_test_int(power_of_two - 1, ((i - 1) / 7) + 1);
        }
        aux_test_int(u64::MAX, 10);
    }

    #[test]
    fn test_skip_vints() {
        let mut buf = Vec::new();
        let vals = [0u64, 1, 127, 128, 16383, 16384, 123456789, u64::MAX];
        for _ in 0..5 {
            for &v in &vals {
                serialize_into_vec(v, &mut buf);
            }
        }
        let expected_len = buf.len();
        buf.extend_from_slice(&[0xFF, 0x00, 0x80]);
        assert_eq!(skip_vints(&buf, vals.len() * 5).unwrap(), expected_len);
        assert!(skip_vints(&buf[..expected_len], vals.len() * 5 + 1).is_err());
    }
}
