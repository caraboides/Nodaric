//! S3 users (access key + secret key) and their helper functions.
//!
//! The secret sits in plaintext in the config state manager (documented
//! trust domain like the raft secret; IAM/policy is a non-goal of
//! Plan 3). Ledger rule: no secret in logs or status — the list therefore
//! shows only access keys with a constant mask.

use std::collections::BTreeMap;

/// Lifecycle of one secret: `Active` authenticates like always, `Revoked`
/// is rejected (user management). Old states default to `Active`.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum SecretStatus {
    #[default]
    Active,
    Revoked,
}

/// One S3 user (one secret = one access-key/secret pair). Generated form
/// (AWS-compatible): 20 chars access key, 40 chars secret, both uppercase
/// letters + digits. The extra fields (`owner`/`status`/`created_ms`/
/// `label`) are user-management data; `serde(default)` keeps old-shape
/// state readable (owner/label empty, status Active, created_ms 0).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct S3User {
    pub access_key: String,
    pub secret: String,
    /// The user (account) that owns this secret; empty = unassigned.
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub status: SecretStatus,
    /// Creation time in milliseconds since the epoch; 0 = unset.
    #[serde(default)]
    pub created_ms: u64,
    /// Free-form note set at creation (e.g. the client name); empty = unset.
    #[serde(default)]
    pub label: String,
}

const ACCESS_KEY_LEN: usize = 20;
const SECRET_LEN: usize = 40;
/// Alphabet for generated keys: uppercase letters + digits (36 chars).
const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

/// One random char without modulo bias: bytes >= 252 (= 36 * 7) are
/// discarded and redrawn.
fn random_char() -> char {
    let mut b = [0u8; 1];
    loop {
        // getrandom 0.4: writes into the buffer, panics only on system
        // failure — the same OS-random path as `cluster keygen`
        // (nodaric-core).
        getrandom::fill(&mut b).expect("no random generator available");
        if b[0] < 252 {
            break;
        }
    }
    ALPHABET[(b[0] % ALPHABET.len() as u8) as usize] as char
}

fn random_string(len: usize) -> String {
    (0..len).map(|_| random_char()).collect()
}

/// Generates a fresh S3 user with OS randomness (20/40 chars). The user is
/// Active; owner/label/created_ms stay empty/0 — the creating command
/// fills them.
pub fn generate_user() -> S3User {
    S3User {
        access_key: random_string(ACCESS_KEY_LEN),
        secret: random_string(SECRET_LEN),
        owner: String::new(),
        status: SecretStatus::Active,
        created_ms: 0,
        label: String::new(),
    }
}

/// Char rule for user-chosen access keys (Plan 5, Task 9):
/// ASCII alphanumerics (`a-z`, `A-Z`, `0-9`), not empty. A `/` would be
/// a fail-closed footgun: `parse_authorization` splits the credential
/// scope at `/` and expects exactly 5 parts — a key with `/` shifts
/// the scope parts, and this key could NEVER authenticate. Generated
/// keys (uppercase + digits) always lie in this set; lower-
/// case letters are allowed for user-chosen keys (acceptance anchor
/// `s3_clients.sh` uses e.g. "acceptance").
pub fn valid_access_key(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Lookup by access key (read path of the verification, Task 10).
pub fn lookup<'a>(users: &'a BTreeMap<String, S3User>, access_key: &str) -> Option<&'a S3User> {
    users.get(access_key)
}

/// Masked secret display for lists/status: constant mask, leaks neither
/// length nor content (ledger rule: no secret in logs/status).
pub fn masked_secret() -> &'static str {
    "********"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_user_form_and_randomness() {
        let mut keys = std::collections::BTreeSet::new();
        for _ in 0..200 {
            let u = generate_user();
            assert_eq!(u.access_key.len(), ACCESS_KEY_LEN);
            assert_eq!(u.secret.len(), SECRET_LEN);
            assert!(
                u.access_key
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()),
                "access_key: {}",
                u.access_key
            );
            assert!(
                u.secret
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()),
                "secret: {}",
                u.secret
            );
            assert!(
                keys.insert(u.access_key.clone()),
                "collision after {} users",
                keys.len()
            );
        }
    }

    /// Plan 5 Task 9: charset limit for user-chosen keys —
    /// `/` is the footgun case, spaces/special chars/non-ASCII
    /// also fail; lowercase letters are allowed.
    #[test]
    fn access_key_char_charset() {
        assert!(valid_access_key("AKIAIOSFODNN7EXAMPLE"));
        assert!(valid_access_key("acceptance"));
        assert!(valid_access_key("AK09"));
        assert!(!valid_access_key(""));
        assert!(!valid_access_key("AK/ID"));
        assert!(!valid_access_key("AK ID"));
        assert!(!valid_access_key("AK-ID"));
        assert!(!valid_access_key("AK_ID"));
        assert!(!valid_access_key("AK.ID"));
        assert!(!valid_access_key("AKÉ"));
    }

    #[test]
    fn s3_user_new_fields_serialize_and_default() {
        // New shape round-trips with owner/status/created_ms/label.
        let u = S3User {
            access_key: "AK".repeat(10),
            secret: "S".repeat(40),
            owner: "laptop".into(),
            status: SecretStatus::Revoked,
            created_ms: 7,
            label: "cli".into(),
        };
        let j = serde_json::to_string(&u).unwrap();
        let back: S3User = serde_json::from_str(&j).unwrap();
        assert_eq!(back, u);
        // A stale (old-shape) JSON without the new fields still deserializes.
        let old = serde_json::json!({"access_key":"AK","secret":"S"}).to_string();
        let back: S3User = serde_json::from_str(&old).unwrap();
        assert_eq!(back.status, SecretStatus::Active);
        assert_eq!(back.owner, "");
    }

    #[test]
    fn lookup_and_masking() {
        let mut users = BTreeMap::new();
        let u = S3User {
            access_key: "AK".repeat(10),
            secret: "S".repeat(40),
            owner: String::new(),
            status: SecretStatus::Active,
            created_ms: 0,
            label: String::new(),
        };
        users.insert(u.access_key.clone(), u);
        assert!(lookup(&users, &"AK".repeat(10)).is_some());
        assert!(lookup(&users, "MISSING").is_none());
        // Constant mask — no length/content leak.
        assert_eq!(masked_secret(), "********");
    }
}
