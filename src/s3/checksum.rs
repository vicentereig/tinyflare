//! S3 checksum headers and the corresponding XML fields.
use super::*;

pub(super) const NAMES: [&str; 5] = ["sha256", "sha1", "crc32", "crc32c", "crc64nvme"];

pub(super) fn kind(algo: &str) -> &'static str {
    if algo == "crc64nvme" {
        "FULL_OBJECT"
    } else {
        "COMPOSITE"
    }
}

pub(crate) fn value(algo: &str, data: &[u8]) -> Result<String> {
    match algo {
        "sha256" => Ok(STANDARD.encode(Sha256::digest(data))),
        "sha1" => Ok(STANDARD.encode(sha1(data))),
        "crc32" => Ok(STANDARD.encode((crc(data, &CRC32, u32::MAX as u64) as u32).to_be_bytes())),
        "crc32c" => Ok(STANDARD.encode((crc(data, &CRC32C, u32::MAX as u64) as u32).to_be_bytes())),
        "crc64nvme" => Ok(STANDARD.encode(crc(data, &NVME, u64::MAX).to_be_bytes())),
        _ => Err(UNSUPPORTED.into()),
    }
}

pub(super) fn field(headers: &HeaderMap) -> Result<Option<(&'static str, &str)>> {
    let mut result = None;
    for algo in NAMES {
        for v in headers.get_all(format!("x-amz-checksum-{algo}")) {
            ensure!(result.is_none(), INVALID);
            result = Some((algo, v.to_str().map_err(|_| INVALID)?));
        }
    }
    Ok(result)
}

pub(super) fn xml_element(algo: &str, value: &str) -> String {
    let kind = algo.to_ascii_uppercase();
    format!("<Checksum{kind}>{value}</Checksum{kind}>")
}

const fn table(polynomial: u64) -> [u64; 256] {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut v = i as u64;
        let mut j = 0;
        while j < 8 {
            v = (v >> 1) ^ if v & 1 == 1 { polynomial } else { 0 };
            j += 1;
        }
        table[i] = v;
        i += 1;
    }
    table
}

const CRC32: [u64; 256] = table(0xedb88320);
const CRC32C: [u64; 256] = table(0x82f63b78);
const NVME: [u64; 256] = table(0xad93d23594c93659u64.reverse_bits());

fn crc(data: &[u8], table: &[u64; 256], mut state: u64) -> u64 {
    for &byte in data {
        state = (state >> 8) ^ table[(state as u8 ^ byte) as usize];
    }
    !state
}

// RFC 3174, used only for the legacy SHA-1 integrity field. Process complete
// blocks in place and pad the final one or two blocks on the stack.
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut state = [
        0x67452301u32,
        0xefcdab89,
        0x98badcfe,
        0x10325476,
        0xc3d2e1f0,
    ];
    let (blocks, tail) = data.as_chunks::<64>();
    let mut pad = [0; 128];
    pad[..tail.len()].copy_from_slice(tail);
    pad[tail.len()] = 0x80;
    let end = if tail.len() < 56 { 64 } else { 128 };
    pad[end - 8..end].copy_from_slice(&(data.len() as u64 * 8).to_be_bytes());
    for block in blocks.iter().chain(pad[..end].as_chunks::<64>().0) {
        let mut w = [0u32; 80];
        for (word, bytes) in w.iter_mut().zip(block.as_chunks::<4>().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = state;
        for (i, word) in w.into_iter().enumerate() {
            let (f, k) = match i {
                0..20 => ((b & c) | (!b & d), 0x5a827999),
                20..40 => (b ^ c ^ d, 0x6ed9eba1),
                40..60 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let next = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            [a, b, c, d, e] = [next, a, b.rotate_left(30), c, d];
        }
        for (v, increment) in state.iter_mut().zip([a, b, c, d, e]) {
            *v = v.wrapping_add(increment);
        }
    }
    let mut result = [0; 20];
    for (bytes, word) in result.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
    result
}
