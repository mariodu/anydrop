use anyhow::{bail, Result};

/// Chunk size (512 KiB) for streaming file and clipboard transfers.
pub const STREAM_CHUNK_SIZE: usize = 512 * 1024;
/// Safety cap (8 MiB) on decompressed chunk size to prevent memory-exhaustion DoS.
pub const MAX_DECOMPRESSED_CHUNK_SIZE: usize = 8 * 1024 * 1024;

/// Adaptive chunk compressor modeled after macOS `sharingd`'s `SDAirDropCompressor`.
/// Probes compressibility with ultra-fast LZ4: if compression saves >= 8% on chunks
/// at least 1 KiB, transmits compressed bytes; otherwise bypasses compression at
/// zero extra wire overhead for already-compressed media (.mp4, .zip, .jpg, .png).
pub fn encode_adaptive_chunk(raw: &[u8]) -> (bool, Vec<u8>) {
    if raw.len() < 1024 {
        return (false, raw.to_vec());
    }
    let compressed = lz4_flex::compress_prepend_size(raw);
    if compressed.len() < (raw.len() * 92) / 100 {
        (true, compressed)
    } else {
        (false, raw.to_vec())
    }
}

pub fn decode_adaptive_chunk(is_compressed: bool, payload: &[u8]) -> Result<Vec<u8>> {
    if !is_compressed {
        if payload.len() > MAX_DECOMPRESSED_CHUNK_SIZE {
            bail!("raw chunk exceeds maximum allowed size ({} bytes)", payload.len());
        }
        return Ok(payload.to_vec());
    }
    if payload.len() < 4 {
        bail!("malformed LZ4 chunk: missing size header");
    }
    let uncompressed_len =
        u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    if uncompressed_len > MAX_DECOMPRESSED_CHUNK_SIZE {
        bail!(
            "declared LZ4 uncompressed size {} exceeds cap {}",
            uncompressed_len,
            MAX_DECOMPRESSED_CHUNK_SIZE
        );
    }
    let decoded = lz4_flex::decompress_size_prepended(payload)
        .map_err(|e| anyhow::anyhow!("LZ4 chunk decompression failed: {}", e))?;
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_compresses_repetitive_text_and_bypasses_random_bytes() {
        let text = "AirDrop Adaptive Compression Test Line\n".repeat(500);
        let (was_compressed, wire) = encode_adaptive_chunk(text.as_bytes());
        assert!(was_compressed, "repetitive text must be LZ4 compressed");
        assert!(wire.len() < text.len() / 4);
        let roundtrip = decode_adaptive_chunk(was_compressed, &wire).unwrap();
        assert_eq!(roundtrip, text.as_bytes());

        // Pseudo-random incompressible stream (simulated encrypted/video bytes)
        let mut random_like = vec![0u8; 32 * 1024];
        let mut state = 0x1234_5678_9abc_def0u64;
        for b in &mut random_like {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *b = (state & 0xff) as u8;
        }
        let (was_compressed_rand, wire_rand) = encode_adaptive_chunk(&random_like);
        assert!(
            !was_compressed_rand,
            "incompressible media/random data must bypass compression"
        );
        assert_eq!(wire_rand.len(), random_like.len());
        let roundtrip_rand = decode_adaptive_chunk(was_compressed_rand, &wire_rand).unwrap();
        assert_eq!(roundtrip_rand, random_like);
    }
}
