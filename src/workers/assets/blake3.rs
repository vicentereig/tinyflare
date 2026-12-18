//! Unkeyed BLAKE3, limited to Wrangler's 16-byte digest prefix. The offline
//! dependency set doesn't include a BLAKE3 crate. See sections 2–4 of
//! https://www.ietf.org/archive/id/draft-aumasson-blake3-00.html.

type Chain = [u32; 8];
const IV: Chain = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];
const START: u32 = 1;
const END: u32 = 2;
const PARENT: u32 = 4;
const ROOT: u32 = 8;
const CHUNK: usize = 1024;

pub(super) fn prefix(input: &[u8]) -> String {
    let words = subtree(input, 0, ROOT);
    hex::encode(
        words[..4]
            .iter()
            .flat_map(|w| w.to_le_bytes())
            .collect::<Vec<_>>(),
    )
}

fn subtree(input: &[u8], counter: u32, root: u32) -> Chain {
    if input.len() > CHUNK {
        // The left subtree is the largest complete tree smaller than the input.
        let split = input.len().next_power_of_two() / 2;
        let (left, right) = input.split_at(split);
        let mut children = [0; 16];
        children[..8].copy_from_slice(&subtree(left, counter, 0));
        children[8..].copy_from_slice(&subtree(right, counter + (split / CHUNK) as u32, 0));
        return compress(IV, children, 0, 64, PARENT | root);
    }
    // Even an empty file has a final block.
    let mut chain = IV;
    let mut rest = input;
    let mut flags = START;
    loop {
        let (block, tail) = rest.split_at(rest.len().min(64));
        let mut padded = [0; 64];
        padded[..block.len()].copy_from_slice(block);
        let words = std::array::from_fn(|i| {
            u32::from_le_bytes(padded[4 * i..4 * i + 4].try_into().unwrap())
        });
        if tail.is_empty() {
            return compress(
                chain,
                words,
                counter,
                block.len() as u32,
                flags | END | root,
            );
        }
        chain = compress(chain, words, counter, 64, flags);
        rest = tail;
        flags = 0;
    }
}

fn compress(chain: Chain, mut m: [u32; 16], counter: u32, len: u32, flags: u32) -> Chain {
    let mut state = [0; 16];
    state[..8].copy_from_slice(&chain);
    state[8..12].copy_from_slice(&IV[..4]);
    state[12..].copy_from_slice(&[counter, 0, len, flags]);
    for _ in 0..7 {
        // Four columns followed by four diagonals.
        for i in 0..8 {
            let (a, step) = (i % 4, i / 4);
            let b = 4 + (a + step) % 4;
            let c = 8 + (a + 2 * step) % 4;
            let d = 12 + (a + 3 * step) % 4;
            for (word, r, s) in [(m[2 * i], 16, 12), (m[2 * i + 1], 8, 7)] {
                state[a] = state[a].wrapping_add(state[b]).wrapping_add(word);
                state[d] = (state[d] ^ state[a]).rotate_right(r);
                state[c] = state[c].wrapping_add(state[d]);
                state[b] = (state[b] ^ state[c]).rotate_right(s);
            }
        }
        m = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8].map(|i| m[i]);
    }
    std::array::from_fn(|i| state[i] ^ state[i + 8])
}

#[test]
fn official_vectors() {
    // https://github.com/BLAKE3-team/BLAKE3/blob/master/test_vectors/test_vectors.json
    for (len, expected) in [
        (0, "af1349b9f5f9a1a6a0404dea36dcc949"),
        (64, "4eed7141ea4a5cd4b788606bd23f46e2"),
        (1024, "42214739f095a406f3fc83deb889744a"),
        (1025, "d00278ae47eb27b34faecf67b4fe263f"),
        (3073, "7124b49501012f81cc7f11ca069ec922"),
        (102400, "bc3e3d41a1146b069abffad3c0d44860"),
    ] {
        let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        assert_eq!(prefix(&data), expected, "input length {len}");
    }
}
