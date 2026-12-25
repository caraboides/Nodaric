//! EC(2,1) erasure codec — XOR single-parity (m=1).
//!
//! A fragment is split into `k` data shards (each `ceil(len/k)`, the last
//! zero-padded) plus one parity shard (the byte-wise XOR of all data shards).
//! Any single lost shard is recoverable as the XOR of all surviving shards
//! (the XOR of all k+1 shards is zero). Spec: `docs/design-ec-hybrid.md`.

/// Error from EC codec operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EcError {
    /// Two or more shards lost — unrecoverable with single parity (m=1).
    TooManyLost,
    /// Wrong number of shards given (expected k+1).
    BadShardCount,
}

/// Encode a fragment into k data shards + 1 parity shard (XOR single parity,
/// EC(2,1)). Returns k+1 shards, each `ceil(fragment.len()/k)` bytes: the k
/// data shards (the last zero-padded) followed by the parity shard (the
/// byte-wise XOR of all data shards).
pub fn encode(fragment: &[u8], k: usize) -> Vec<Vec<u8>> {
    let shard_len = fragment.len().div_ceil(k);
    let mut shards: Vec<Vec<u8>> = Vec::with_capacity(k + 1);
    for i in 0..k {
        let mut shard = vec![0u8; shard_len];
        let start = i * shard_len;
        if start < fragment.len() {
            let end = (start + shard_len).min(fragment.len());
            shard[..end - start].copy_from_slice(&fragment[start..end]);
        }
        shards.push(shard);
    }
    let mut parity = vec![0u8; shard_len];
    for s in &shards {
        for (j, b) in s.iter().enumerate() {
            parity[j] ^= b;
        }
    }
    shards.push(parity);
    shards
}

/// Decode a fragment from k+1 shards (at most one `None` = lost). Recovers
/// the lost shard as the XOR of all surviving shards, concatenates the k data
/// shards, and trims to `frag_len`. Two or more lost -> [`EcError::TooManyLost`];
/// wrong shard count -> [`EcError::BadShardCount`].
pub fn decode(
    shards: &[Option<Vec<u8>>],
    k: usize,
    frag_len: usize,
) -> Result<Vec<u8>, EcError> {
    if shards.len() != k + 1 {
        return Err(EcError::BadShardCount);
    }
    let full = recover_all(shards)?;
    let mut out = Vec::with_capacity(frag_len);
    for s in &full[..k] {
        out.extend_from_slice(s);
    }
    out.truncate(frag_len);
    Ok(out)
}

/// Reconstruct a single lost shard (`lost_index`) from the surviving shards —
/// the XOR of all present shards. Used by the rebuild worker (Task 5).
/// `frag_len` is accepted for signature symmetry with [`decode`]; the shard
/// length follows from the surviving shards.
pub fn reconstruct_shard(
    shards: &[Option<Vec<u8>>],
    k: usize,
    lost_index: usize,
    _frag_len: usize,
) -> Result<Vec<u8>, EcError> {
    if shards.len() != k + 1 || lost_index >= k + 1 {
        return Err(EcError::BadShardCount);
    }
    let full = recover_all(shards)?;
    Ok(full[lost_index].clone())
}

/// Fill a single `None` (the lost shard = XOR of all present shards, since
/// the XOR of all k+1 shards is zero) and return all k+1 shards. Two or more
/// `None` -> [`EcError::TooManyLost`].
fn recover_all(shards: &[Option<Vec<u8>>]) -> Result<Vec<Vec<u8>>, EcError> {
    if shards.iter().filter(|s| s.is_none()).count() >= 2 {
        return Err(EcError::TooManyLost);
    }
    let shard_len = shards.iter().flatten().next().map_or(0, |s| s.len());
    let lost = shards.iter().position(|s| s.is_none());
    let mut full = Vec::with_capacity(shards.len());
    if let Some(li) = lost {
        let mut rec = vec![0u8; shard_len];
        for s in shards.iter().flatten() {
            for (j, b) in s.iter().enumerate() {
                rec[j] ^= b;
            }
        }
        for (i, s) in shards.iter().enumerate() {
            full.push(if i == li { rec.clone() } else { s.clone().unwrap() });
        }
    } else {
        for s in shards {
            full.push(s.clone().unwrap());
        }
    }
    Ok(full)
}

#[cfg(test)]
mod tests {
    use super::{decode, encode, reconstruct_shard, EcError};

    fn present(shards: &[Vec<u8>]) -> Vec<Option<Vec<u8>>> {
        shards.iter().map(|s| Some(s.clone())).collect()
    }

    #[test]
    fn encode_decode_roundtrip() {
        let frag = b"hello world!!";
        let shards = encode(frag, 2);
        assert_eq!(shards.len(), 3);
        assert_eq!(
            decode(&present(&shards), 2, frag.len()).unwrap(),
            frag.to_vec()
        );
    }

    #[test]
    fn decode_recovers_lost_data_shard() {
        let frag = b"hello world!!";
        let shards = encode(frag, 2);
        let mut p = present(&shards);
        p[0] = None;
        assert_eq!(decode(&p, 2, frag.len()).unwrap(), frag.to_vec());
    }

    #[test]
    fn decode_recovers_lost_parity() {
        let frag = b"hello world!!";
        let shards = encode(frag, 2);
        let mut p = present(&shards);
        p[2] = None;
        assert_eq!(decode(&p, 2, frag.len()).unwrap(), frag.to_vec());
    }

    #[test]
    fn decode_two_lost_is_error() {
        let frag = b"hello world!!";
        let shards = encode(frag, 2);
        let mut p = present(&shards);
        p[0] = None;
        p[2] = None;
        assert!(matches!(decode(&p, 2, frag.len()), Err(EcError::TooManyLost)));
    }

    #[test]
    fn decode_wrong_shard_count_is_error() {
        // k=2 expects k+1=3 shards; given 1.
        assert!(matches!(
            decode(&[Some(vec![0u8])], 2, 0),
            Err(EcError::BadShardCount)
        ));
    }

    #[test]
    fn encode_pads_uneven_fragment() {
        let frag = b"abcde"; // 5 bytes, k=2 -> 3-byte data shards
        let shards = encode(frag, 2);
        assert_eq!(shards[0].len(), 3);
        assert_eq!(shards[1].len(), 3);
        assert_eq!(shards[2].len(), 3);
        assert_eq!(
            decode(&present(&shards), 2, frag.len()).unwrap(),
            frag.to_vec()
        );
    }

    #[test]
    fn reconstruct_shard_matches_original() {
        let frag = b"hello world!!"; // 12 bytes -> 6-byte shards
        let shards = encode(frag, 2);
        for i in 0..shards.len() {
            let mut p = present(&shards);
            p[i] = None;
            assert_eq!(
                reconstruct_shard(&p, 2, i, frag.len()).unwrap(),
                shards[i],
                "shard {i}"
            );
        }
    }
}