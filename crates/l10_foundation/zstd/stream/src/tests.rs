use super::*;

fn zstd_compress(plaintext: &[u8]) -> Vec<u8> {
    zstd::encode_all(plaintext, 3).unwrap()
}

#[test]
fn maybe_zstd_writer_decompresses_when_magic_matches_and_requested() {
    // Common case for an encrypted-and-compressed stream: the
    // decrypt stage emits zstd-magic bytes followed by the rest
    // of the compressed frame; the writer pipes everything
    // through the decoder and the destination ends up holding
    // the original plaintext.
    let plaintext: Vec<u8> = (0u32..200_000).map(|i| (i % 251) as u8).collect();
    let compressed = zstd_compress(&plaintext);
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = MaybeZstdDecodingWriter::new(&mut buf, /* decompress_if_zstd */ true);
    // Write in two odd-sized chunks straddling the magic boundary
    // so the peek-then-decide branch exercises both "fewer than 4
    // bytes pending" and "decision made mid-write".
    let (first, second) = compressed.split_at(2);
    writer.write_all(first).unwrap();
    writer.write_all(second).unwrap();
    let decompressed = writer.finish().unwrap();
    assert!(
        decompressed,
        "magic matched + opt-in → must have decompressed"
    );
    assert_eq!(buf, plaintext);
}

#[test]
fn maybe_zstd_writer_preserves_raw_bytes_when_opt_out() {
    // A caller whose own validating decoder must see the wire
    // bytes sets `decompress_if_zstd = false`; the writer must
    // then NOT decompress even when the bytes start with zstd
    // magic.
    let plaintext = b"any bytes here";
    let compressed = zstd_compress(plaintext);
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = MaybeZstdDecodingWriter::new(&mut buf, /* decompress_if_zstd */ false);
    writer.write_all(&compressed).unwrap();
    let decompressed = writer.finish().unwrap();
    assert!(!decompressed, "raw mode must keep bytes compressed");
    assert_eq!(buf, compressed);
}

#[test]
fn maybe_zstd_writer_passes_non_magic_bytes_through() {
    // Plaintext that doesn't start with the zstd magic — even
    // when the caller asks for decompression — must land
    // unchanged. Guards against a misfire where the writer
    // would route arbitrary plaintext through the zstd decoder.
    let plaintext = b"hello, plaintext stream";
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = MaybeZstdDecodingWriter::new(&mut buf, true);
    writer.write_all(plaintext).unwrap();
    let decompressed = writer.finish().unwrap();
    assert!(!decompressed, "non-magic input must not be decompressed");
    assert_eq!(buf, plaintext);
}

#[test]
fn maybe_zstd_writer_handles_sub_magic_input() {
    // An adversarial edge case: plaintext shorter than the
    // 4-byte magic. The writer must still flush whatever it
    // saw on `finish()` rather than swallow the bytes.
    let plaintext = b"hi";
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = MaybeZstdDecodingWriter::new(&mut buf, true);
    writer.write_all(plaintext).unwrap();
    let decompressed = writer.finish().unwrap();
    assert!(!decompressed);
    assert_eq!(buf, plaintext);
}

#[test]
fn maybe_zstd_writer_rejects_truncated_frame() {
    // A frame cut short must fail at `finish` rather than commit the
    // output decoded before the cut.
    let plaintext: Vec<u8> = (0u32..200_000).map(|i| (i % 251) as u8).collect();
    let compressed = zstd_compress(&plaintext);
    let truncated = compressed
        .get(..compressed.len() / 2)
        .expect("half of the frame");
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = MaybeZstdDecodingWriter::new(&mut buf, true);
    writer.write_all(truncated).unwrap();
    let error = writer
        .finish()
        .expect_err("a truncated frame must not finish");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{error}");
}

#[test]
fn output_cap_admits_exactly_the_cap_and_refuses_more() {
    let mut out = Vec::new();
    let mut capped = DecodedOutputCap::new(&mut out, Some(8));
    capped.write_all(b"12345678").expect("writes up to the cap");
    let error = capped.write(b"9").expect_err("the byte past the cap");
    assert!(is_output_cap_exceeded(&error), "{error}");
    assert_eq!(out, b"12345678", "a refused write leaves no prefix");

    let mut out = Vec::new();
    DecodedOutputCap::new(&mut out, None)
        .write_all(&[7; 64])
        .expect("an uncapped writer passes everything");
    assert_eq!(out.len(), 64);
}

#[test]
fn output_cap_overflow_is_distinguishable_from_other_io_errors() {
    assert!(!is_output_cap_exceeded(&std::io::Error::other("disk full")));
    assert!(!is_output_cap_exceeded(&std::io::Error::from(
        std::io::ErrorKind::UnexpectedEof
    )));
}

#[test]
fn output_cap_overflow_survives_the_decoding_writers_final_flush() {
    // Small enough that every decoded byte stays in the writer's buffer
    // until `finish` flushes it into the capped sink.
    let plaintext = vec![b'f'; 1024];
    let mut out = Vec::new();
    let mut writer = MaybeZstdDecodingWriter::with_sink_selector(&mut out, true, |sink, _| {
        Ok(DecodedOutputCap::new(sink, Some(1023)))
    });
    writer
        .write_all(&zstd_compress(&plaintext))
        .expect("decoded bytes stay buffered");
    let error = writer
        .finish()
        .expect_err("the final flush crosses the cap");
    assert!(is_output_cap_exceeded(&error), "{error}");
}
