//! Strict decoder for standard, padded base64, the encoding of binary result bodies.

/// Decodes `input`, returning `None` unless it is canonical padded standard base64.
pub(crate) fn decode(input: &[u8]) -> Option<Vec<u8>> {
    let (quads, []) = input.as_chunks::<4>() else {
        return None;
    };
    let mut out = Vec::with_capacity(quads.len() * 3);
    let mut quads = quads.iter().peekable();
    while let Some(&[a, b, c, d]) = quads.next() {
        let last = quads.peek().is_none();
        let (a, b) = (sextet(a)?, sextet(b)?);
        match (c, d) {
            (b'=', b'=') if last => {
                if b & 0x0f != 0 {
                    return None;
                }
                out.push(a << 2 | b >> 4);
            }
            (c, b'=') if last => {
                let c = sextet(c)?;
                if c & 0x03 != 0 {
                    return None;
                }
                out.extend([a << 2 | b >> 4, b << 4 | c >> 2]);
            }
            (c, d) => {
                let (c, d) = (sextet(c)?, sextet(d)?);
                out.extend([a << 2 | b >> 4, b << 4 | c >> 2, c << 6 | d]);
            }
        }
    }
    Some(out)
}

fn sextet(symbol: u8) -> Option<u8> {
    match symbol {
        b'A'..=b'Z' => Some(symbol - b'A'),
        b'a'..=b'z' => Some(symbol - b'a' + 26),
        b'0'..=b'9' => Some(symbol - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::base64::decode;

    #[test]
    fn decodes_rfc4648_vectors() {
        for (encoded, plain) in [
            ("", ""),
            ("Zg==", "f"),
            ("Zm8=", "fo"),
            ("Zm9v", "foo"),
            ("Zm9vYg==", "foob"),
            ("Zm9vYmE=", "fooba"),
            ("Zm9vYmFy", "foobar"),
        ] {
            assert_eq!(
                decode(encoded.as_bytes()).unwrap(),
                plain.as_bytes(),
                "{encoded}"
            );
        }
    }

    #[test]
    fn decodes_binary_and_the_full_alphabet() {
        assert_eq!(decode(b"/wA=").unwrap(), [0xff, 0x00]);
        assert_eq!(decode(b"//79").unwrap(), [0xff, 0xfe, 0xfd]);
        assert_eq!(decode(b"+/+/").unwrap(), [0xfb, 0xff, 0xbf]);
        let all: Vec<u8> = (0..=255).collect();
        let encoded = concat!(
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+",
            "P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9",
            "fn+AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq+wsbKztLW2t7i5uru8",
            "vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t/g4eLj5OXm5+jp6uvs7e7v8PHy8/T19vf4+fr7",
            "/P3+/w==",
        );
        assert_eq!(decode(encoded.as_bytes()).unwrap(), all);
    }

    #[test]
    fn rejects_malformed_input() {
        for bad in [
            "!!", "Zg", "Zg=", "Zm9", "Zg==Zg==", "Z===", "=Zg=", "Zh==", "Zm9=", "Zm9v\n", "Zm-v",
            "Zm_v",
        ] {
            assert_eq!(decode(bad.as_bytes()), None, "{bad:?}");
        }
    }
}
