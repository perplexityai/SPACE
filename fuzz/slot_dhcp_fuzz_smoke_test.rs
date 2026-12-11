use pplx_space_net_common::slot_dhcp::{GUEST, MAX_PACKET, response};

const SEED_DISCOVER: &[u8] = include_bytes!("seeds/slot_dhcp/discover");
const SEED_REQUEST: &[u8] = include_bytes!("seeds/slot_dhcp/request");

/// Mirrors `fuzz/fuzz_targets/slot_dhcp.rs` so Bazel CI exercises the exact
/// parser invariants on every PR without requiring nightly libFuzzer.
fn check_slot_dhcp_invariants(bytes: &[u8]) -> Option<Vec<u8>> {
    let mac = bytes
        .get(28..34)
        .and_then(|value| value.try_into().ok())
        .unwrap_or([0; 6]);
    if let Ok(Some(reply)) = response(bytes, mac) {
        assert!(reply.len() <= MAX_PACKET);
        let address = if reply.get(242) == Some(&6) {
            [0; 4]
        } else {
            GUEST
        };
        assert_eq!(reply.get(16..20), Some(address.as_slice()));
        assert_eq!(reply.get(28..34), Some(mac.as_slice()));
        return Some(reply);
    }
    None
}

struct XorShift64(u64);

impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        if bound == 0 {
            return 0;
        }
        (self.next() as usize) % bound
    }
}

#[test]
fn seed_corpus_produces_valid_replies() {
    for (name, seed) in [("discover", SEED_DISCOVER), ("request", SEED_REQUEST)] {
        let reply = check_slot_dhcp_invariants(seed);
        assert!(
            reply.is_some(),
            "seed `{name}` should produce a valid DHCP reply"
        );
    }
}

#[test]
fn seed_truncations_and_single_byte_mutations_preserve_invariants() {
    for seed in [SEED_DISCOVER, SEED_REQUEST] {
        for len in 0..=seed.len() {
            let _ = check_slot_dhcp_invariants(&seed[..len]);
        }
        for offset in 0..seed.len() {
            for value in [0x00u8, 0x01, 0x35, 0x53, 0xfe, 0xff] {
                let mut mutated = seed.to_vec();
                mutated[offset] = value;
                let _ = check_slot_dhcp_invariants(&mutated);
            }
        }
    }
}

#[test]
fn deterministic_fuzz_smoke_preserves_invariants() {
    let mut rng = XorShift64(0x5a17_d4c9_2026_0001);
    let seeds = [SEED_DISCOVER, SEED_REQUEST];

    for iter in 0..10_000usize {
        let mut buf = if iter % 5 == 0 {
            let len = rng.next_usize(MAX_PACKET + 256);
            (0..len).map(|_| rng.next() as u8).collect::<Vec<u8>>()
        } else {
            let mut mutated = seeds[iter % seeds.len()].to_vec();
            let edits = 1 + rng.next_usize(6);
            for _ in 0..edits {
                match rng.next_usize(4) {
                    0 if !mutated.is_empty() => {
                        let idx = rng.next_usize(mutated.len());
                        mutated[idx] = rng.next() as u8;
                    }
                    1 if !mutated.is_empty() => {
                        let idx = rng.next_usize(mutated.len());
                        mutated[idx] ^= 1u8 << rng.next_usize(8);
                    }
                    2 if mutated.len() < MAX_PACKET + 128 => {
                        let idx = rng.next_usize(mutated.len() + 1);
                        mutated.insert(idx, rng.next() as u8);
                    }
                    3 if !mutated.is_empty() => {
                        let idx = rng.next_usize(mutated.len());
                        mutated.remove(idx);
                    }
                    _ => {}
                }
            }
            mutated
        };
        if iter % 97 == 0 {
            buf.resize(MAX_PACKET + 64, 0xff);
        }
        let _ = check_slot_dhcp_invariants(&buf);
    }
}
