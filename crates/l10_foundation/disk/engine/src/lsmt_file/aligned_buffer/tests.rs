// Ported from AgentENV storage/util/src/aligned_buffer.rs L114-169 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;

#[test]
fn test_new_and_rw() {
    let mut buf = AlignedBuffer::new(512, 512).expect("alloc 512-byte aligned buffer");
    assert_eq!(buf.len(), 512);
    assert!(!buf.is_empty());

    // Write a pattern and read it back.
    buf.as_mut().fill(0xAB);
    assert!(buf.as_ref().iter().all(|&b| b == 0xAB));
}

#[test]
fn test_ptr_is_aligned() {
    for &align in &[512usize, 4096usize] {
        let buf = AlignedBuffer::new(align, align).expect("alloc aligned buffer");
        let ptr = buf.as_ref().as_ptr() as usize;
        assert_eq!(
            ptr % align,
            0,
            "buffer pointer {ptr:#x} is not aligned to {align}"
        );
    }
}

#[test]
fn test_into_sub_range() {
    let mut buf = AlignedBuffer::new(1024, 512).expect("alloc 1024-byte buffer");
    // Fill with two distinct halves.
    buf.as_mut()[..512].fill(0x11);
    buf.as_mut()[512..].fill(0x22);

    // Sub-range spanning parts of both halves.
    let sub = buf.into_sub_range(256..768).expect("valid sub-range");
    assert_eq!(sub.len(), 512);
    assert!(sub.as_ref()[..256].iter().all(|&b| b == 0x11));
    assert!(sub.as_ref()[256..].iter().all(|&b| b == 0x22));
}

#[test]
fn test_into_sub_range_invalid() {
    let buf = AlignedBuffer::new(512, 512).expect("alloc buffer");
    // start >= end
    buf.into_sub_range(256..256).unwrap_err();

    let buf = AlignedBuffer::new(512, 512).expect("alloc buffer");
    // end exceeds allocation size
    buf.into_sub_range(0..513).unwrap_err();
}

#[test]
fn test_zero_size_rejected() {
    let err = AlignedBuffer::new(0, 512).expect_err("zero-size should fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}
