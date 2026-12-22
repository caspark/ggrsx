// special thanks to james7132

use super::protocol::PENDING_OUTPUT_SIZE;

const MAX_DECODED_INPUT_BYTES: usize = 8 * 1024 * 1024;
const MAX_STREAM_BYTES: usize = MAX_DECODED_INPUT_BYTES + 4 * PENDING_OUTPUT_SIZE;

pub(crate) fn encode<'a>(
    reference: &'a [u8],
    pending_input: impl Iterator<Item = &'a Vec<u8>>,
) -> Vec<u8> {
    // first, do a XOR encoding to the reference input (will probably lead to a lot of same bits in sequence)
    let buf = delta_encode(reference, pending_input);
    // then, RLE encode the buffer (making use of the property mentioned above)
    bitfield_rle::encode(buf)
}

fn delta_encode<'a>(ref_bytes: &'a [u8], pending_input: impl Iterator<Item = &'a Vec<u8>>) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut base = ref_bytes;

    for input in pending_input {
        // Write the length of this input so the decoder can split correctly.
        // A serialized input can exceed the u16 range even if the compressed packet fits in UDP.
        bytes.extend_from_slice(&(input.len() as u32).to_le_bytes());

        // XOR against the base up to the shorter of the two, append remainder as-is
        for (b1, b2) in base.iter().zip(input.iter()) {
            bytes.push(b1 ^ b2);
        }
        if input.len() > base.len() {
            bytes.extend_from_slice(&input[base.len()..]);
        }

        base = input;
    }
    bytes
}

pub(crate) fn decode(
    reference: &[u8],
    data: &[u8],
) -> Result<Vec<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> {
    // The upstream RLE decoder trusts varint lengths when indexing and allocating. Decode
    // the same runs from checked slices instead. Limit expanded data, not just wire bytes.
    let mut runs = data;
    let mut buf = Vec::new();
    while !runs.is_empty() {
        let mut tag = 0u32;
        let mut shift = 0;
        loop {
            let (&byte, rest) = runs.split_first().ok_or("truncated RLE run")?;
            runs = rest;
            if shift == 28 && byte > 15 {
                return Err("oversized RLE run".into());
            }
            tag |= u32::from(byte & 127) << shift;
            if byte < 128 {
                break;
            }
            shift += 7;
        }
        let repeated = tag & 1 != 0;
        let len = (tag >> if repeated { 2 } else { 1 }) as usize;
        if len > MAX_STREAM_BYTES - buf.len() {
            return Err("expanded input too large".into());
        }
        if repeated {
            buf.resize(buf.len() + len, if tag & 2 != 0 { 255 } else { 0 });
        } else {
            let (literal, rest) = runs.split_at_checked(len).ok_or("truncated literal run")?;
            buf.extend_from_slice(literal);
            runs = rest;
        }
    }

    // decode the delta-encoding
    delta_decode(reference, &buf)
}

fn delta_decode(
    ref_bytes: &[u8],
    data: &[u8],
) -> Result<Vec<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> {
    let mut output: Vec<Vec<u8>> = Vec::new();
    let mut remaining = data;
    while !remaining.is_empty() {
        if output.len() == PENDING_OUTPUT_SIZE {
            return Err("too many pending inputs".into());
        }
        let (prefix, rest) = remaining.split_first_chunk::<4>().ok_or("truncated length prefix")?;
        let len = u32::from_le_bytes(*prefix) as usize;
        let (encoded, rest) = rest.split_at_checked(len).ok_or("truncated input data")?;
        remaining = rest;
        let base = output.last().map_or(ref_bytes, Vec::as_slice);

        // XOR against the base up to the shorter of the two, append remainder as-is
        let mut decoded = encoded.to_vec();
        for (d, b) in decoded.iter_mut().zip(base.iter()) {
            *d ^= b;
        }

        output.push(decoded);
    }

    // Only the length prefixes of frames actually present are exempt from the payload limit
    if data.len() - 4 * output.len() > MAX_DECODED_INPUT_BYTES {
        return Err("expanded input too large".into());
    }
    Ok(output)
}

// #########
// # TESTS #
// #########

#[cfg(test)]
mod compression_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn encode_decode_round_trip(
            reference in prop::collection::vec(any::<u8>(), 0..32),
            inputs in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..32), 0..32)
        ) {
            let encoded = encode(&reference, inputs.iter());
            let decoded = decode(&reference, &encoded).unwrap();
            assert_eq!(inputs, decoded, "original input (left) should match decoded (right)");
        }

        #[test]
        fn decode_arbitrary_input_never_panics(
            reference in prop::collection::vec(any::<u8>(), 0..2048),
            bytes in prop::collection::vec(any::<u8>(), 0..2048)
        ) {
            let _ = decode(&reference, &bytes);
        }
    }

    #[test]
    fn test_encode_decode() {
        let ref_input = vec![0, 0, 0, 1];
        let inp0: Vec<u8> = vec![0, 0, 1, 0];
        let inp1: Vec<u8> = vec![0, 0, 1, 1];
        let inp2: Vec<u8> = vec![0, 1, 0, 0];
        let inp3: Vec<u8> = vec![0, 1, 0, 1];
        let inp4: Vec<u8> = vec![0, 1, 1, 0];

        let pend_inp = vec![inp0, inp1, inp2, inp3, inp4];

        let encoded = encode(&ref_input, pend_inp.iter());
        let decoded = decode(&ref_input, &encoded).unwrap();

        assert!(pend_inp == decoded);
    }

    #[test]
    fn test_encode_decode_identical_to_reference() {
        let reference = vec![1, 2, 3, 4];
        let inputs = vec![reference.clone(), reference.clone()];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_encode_decode_single_input() {
        let reference = vec![0u8; 4];
        let inputs = vec![vec![1u8, 2, 3, 4]];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_encode_decode_all_zeros() {
        let reference = vec![0u8; 4];
        let inputs = vec![vec![0u8; 4], vec![0u8; 4], vec![0u8; 4]];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_encode_decode_variable_size() {
        // simulate an enum whose variants serialize to different sizes
        let reference = vec![0u8; 1];
        let inputs = vec![
            vec![1u8],                // 1 byte variant
            vec![2u8, 10, 20],        // 3 byte variant
            vec![1u8],                // back to 1 byte
            vec![3u8, 1, 2, 3, 4, 5], // 6 byte variant
        ];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_encode_decode_empty_inputs() {
        let reference = vec![1u8, 2, 3, 4];
        let inputs: Vec<Vec<u8>> = vec![];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_encode_decode_input_shorter_than_reference() {
        let reference = vec![1u8, 2, 3, 4];
        let inputs = vec![vec![0u8, 1], vec![5u8, 6, 7, 8]];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_encode_decode_input_size_alternating() {
        // each input is delta-encoded against the previous input, not the reference —
        // this verifies that the base advances correctly through the sequence
        let reference = vec![0u8; 2];
        let inputs = vec![
            vec![1u8, 2, 3, 4, 5, 6],
            vec![7u8, 8],
            vec![9u8, 10, 11, 12, 13, 14],
            vec![15u8, 16],
        ];
        let encoded = encode(&reference, inputs.iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, inputs);
    }

    #[test]
    fn test_decode_garbage_bytes_never_panics() {
        let reference = vec![0u8; 4];
        // pre-RLE-encode each garbage payload so bitfield_rle::decode succeeds and our
        // delta_decode layer receives the raw garbage — none of these should panic
        let cases: &[&[u8]] = &[
            &[],
            &[0xFF],
            &[0x00, 0x00],
            &[0xFF, 0xFF, 0xFF, 0xFF],
            &[0x01, 0x00, 0x00],
            &[0x00, 0x01, 0x00],
        ];
        for &garbage in cases {
            let rle_encoded = bitfield_rle::encode(garbage);
            let _ = decode(&reference, &rle_encoded);
        }
    }

    #[test]
    fn test_decode_truncated_length_prefix_returns_error() {
        let reference = vec![0u8; 4];
        // only 1 byte — not enough for a length prefix
        let bad_data = bitfield_rle::encode(vec![0x01]);
        assert!(decode(&reference, &bad_data).is_err());
    }

    #[test]
    fn test_decode_truncated_varint_returns_error() {
        let reference = vec![0u8; 4];
        assert!(decode(&reference, &[0x80]).is_err());
        assert!(decode(&reference, &[0xFF, 0x80]).is_err());
    }

    #[test]
    fn test_decode_huge_rle_length_returns_error_without_allocating() {
        fn varint(mut value: u64) -> Vec<u8> {
            let mut out = Vec::new();
            while value > 0x7f {
                out.push((value as u8) | 0x80);
                value >>= 7;
            }
            out.push(value as u8);
            out
        }

        let reference = vec![0u8; 4];
        // repeat run of 2^40 zero bytes: (len << 2) | 1
        let huge = varint((1u64 << 40) << 2 | 1);
        assert!(decode(&reference, &huge).is_err());

        // non-repeat run declaring four literal bytes but providing two
        let mut truncated = varint(4 << 1);
        truncated.extend_from_slice(&[1, 2]);
        assert!(decode(&reference, &truncated).is_err());
    }

    #[test]
    fn test_encode_decode_input_larger_than_u16() {
        let reference = vec![0u8; 70_000];
        let input = vec![0xA5u8; 70_000];
        let encoded = encode(&reference, [&input].into_iter());
        let decoded = decode(&reference, &encoded).unwrap();
        assert_eq!(decoded, vec![input]);
    }

    #[test]
    fn test_decode_truncated_input_data_returns_error() {
        let reference = vec![0u8; 4];
        // length prefix says 10 bytes but only 2 follow
        let mut raw = vec![];
        raw.extend_from_slice(&10u32.to_le_bytes());
        raw.extend_from_slice(&[0x01, 0x02]);
        let bad_data = bitfield_rle::encode(raw);
        assert!(decode(&reference, &bad_data).is_err());
    }
}
