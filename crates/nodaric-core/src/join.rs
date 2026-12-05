//! Join-Token: signierte, ablaufbare JWTs (Ed25519, Alg `EdDSA`).
//!
//! Kurz entschieden statt jsonwebtoken zu nutzen: die Schlüsselformat-Interop
//! (dalek 3 <-> jsonwebtoken 12) ist ungetestet; das Format bleibt ein normales
//! JWT, das jede Standard-Bibliothek verifizieren kann.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use ed25519_dalek::VerifyingKey;
use serde::{Deserialize, Serialize};

use crate::config::Weights;
use crate::identity::{ClusterKey, NodeId};

/// Toleranz für Uhrabweichung zwischen Token-Aussteller und Prüfer.
const CLOCK_LEEWAY_SECS: u64 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinClaims {
    pub cluster_id: String,
    pub node_id: NodeId,
    /// Base64 (standard, mit Padding) des 32-Byte-Ed25519-Public-Keys.
    pub public_key: String,
    pub weights: Weights,
    /// Ablaufzeit, Unix-Sekunden.
    pub exp: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum JoinError {
    #[error("Token ist nicht wohlgeformt")]
    Malformed,
    #[error("Signatur ungültig")]
    InvalidSignature,
    #[error("Token abgelaufen")]
    Expired,
    #[error("Token gehört zu einem anderen Cluster")]
    WrongCluster,
    #[error("node_id passt nicht zum public_key")]
    KeyMismatch,
}

/// Signiert Join-Tokens mit dem Cluster-Schlüssel.
pub struct JoinToken;

impl JoinToken {
    pub fn issue(key: &ClusterKey, claims: &JoinClaims) -> Result<String, JoinError> {
        claims
            .weights
            .validate()
            .map_err(|_| JoinError::Malformed)?;
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"EdDSA","typ":"JWT"}"#);
        let payload =
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).map_err(|_| JoinError::Malformed)?);
        let signing_input = format!("{header}.{payload}");
        let sig = key.sign(signing_input.as_bytes());
        Ok(format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(sig.to_bytes())
        ))
    }

    /// Prüft Struktur, Signatur, Ablauf, Cluster-Zugehörigkeit und ID-Konsistenz.
    pub fn verify(
        token: &str,
        key: &VerifyingKey,
        cluster_id: &str,
    ) -> Result<JoinClaims, JoinError> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err(JoinError::Malformed);
        }
        let header = URL_SAFE_NO_PAD
            .decode(parts[0])
            .map_err(|_| JoinError::Malformed)?;
        if header != br#"{"alg":"EdDSA","typ":"JWT"}"#[..] {
            return Err(JoinError::Malformed);
        }
        // Nur der deklarierte Algorithmus wird akzeptiert (kein Algorithmus-Downgrade).
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(parts[2])
            .map_err(|_| JoinError::Malformed)?;
        let sig: ed25519_dalek::Signature =
            ed25519_dalek::Signature::try_from(sig_bytes.as_slice())
                .map_err(|_| JoinError::Malformed)?;
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        key.verify_strict(signing_input.as_bytes(), &sig)
            .map_err(|_| JoinError::InvalidSignature)?;

        let payload = URL_SAFE_NO_PAD
            .decode(parts[1])
            .map_err(|_| JoinError::Malformed)?;
        let claims: JoinClaims =
            serde_json::from_slice(&payload).map_err(|_| JoinError::Malformed)?;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if claims.exp.saturating_add(CLOCK_LEEWAY_SECS) < now {
            return Err(JoinError::Expired);
        }
        if claims.cluster_id != cluster_id {
            return Err(JoinError::WrongCluster);
        }
        claims
            .weights
            .validate()
            .map_err(|_| JoinError::Malformed)?;
        let pk = base64::engine::general_purpose::STANDARD
            .decode(&claims.public_key)
            .map_err(|_| JoinError::Malformed)?;
        let pk32: [u8; 32] = pk.as_slice().try_into().map_err(|_| JoinError::Malformed)?;
        let vk = VerifyingKey::from_bytes(&pk32).map_err(|_| JoinError::Malformed)?;
        if NodeId::from_public_key(&vk) != claims.node_id {
            return Err(JoinError::KeyMismatch);
        }
        Ok(claims)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::NodeIdentity;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn key() -> ClusterKey {
        ClusterKey::generate()
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    fn claims_for(identity: &NodeIdentity, exp: u64) -> JoinClaims {
        JoinClaims {
            cluster_id: "test".into(),
            node_id: identity.node_id(),
            public_key: base64::engine::general_purpose::STANDARD
                .encode(identity.public_key().as_bytes()),
            weights: Weights {
                metadata: 3000,
                data: 7000,
            },
            exp,
        }
    }

    #[test]
    fn roundtrip_preserves_claims() {
        let k = key();
        let id = NodeIdentity::generate();
        let claims = claims_for(&id, now_secs() + 60);
        let token = JoinToken::issue(&k, &claims).unwrap();
        let back = JoinToken::verify(&token, &k.verifying_key(), "test").unwrap();
        assert_eq!(back, claims);
    }

    #[test]
    fn rejects_expired_token() {
        let k = key();
        let id = NodeIdentity::generate();
        let claims = claims_for(&id, 1);
        let token = JoinToken::issue(&k, &claims).unwrap();
        assert!(matches!(
            JoinToken::verify(&token, &k.verifying_key(), "test"),
            Err(JoinError::Expired)
        ));
    }

    #[test]
    fn rejects_tampered_payload() {
        let k = key();
        let id = NodeIdentity::generate();
        let token = JoinToken::issue(&k, &claims_for(&id, now_secs() + 60)).unwrap();
        let mut bad = token.clone();
        let payload_start = bad.find('.').unwrap() + 1;
        let payload_end = bad.find('.').unwrap() + bad[payload_start..].find('.').unwrap();
        let mut chars: Vec<char> = bad.chars().collect();
        let flip_at = payload_start + 5;
        chars[flip_at] = if chars[flip_at] == 'A' { 'B' } else { 'A' };
        bad = chars.into_iter().collect();
        // payload_end nur für Lesbarkeit; Änderung liegt im Payload
        let _ = payload_end;
        assert!(matches!(
            JoinToken::verify(&bad, &k.verifying_key(), "test"),
            Err(JoinError::InvalidSignature) | Err(JoinError::Malformed)
        ));
    }

    #[test]
    fn rejects_foreign_cluster_id() {
        let k = key();
        let id = NodeIdentity::generate();
        let token = JoinToken::issue(&k, &claims_for(&id, now_secs() + 60)).unwrap();
        assert!(matches!(
            JoinToken::verify(&token, &k.verifying_key(), "other"),
            Err(JoinError::WrongCluster)
        ));
    }

    #[test]
    fn rejects_node_id_not_matching_public_key() {
        let k = key();
        let id = NodeIdentity::generate();
        let mut claims = claims_for(&id, now_secs() + 60);
        claims.node_id = NodeIdentity::generate().node_id();
        let token = JoinToken::issue(&k, &claims).unwrap();
        assert!(matches!(
            JoinToken::verify(&token, &k.verifying_key(), "test"),
            Err(JoinError::KeyMismatch)
        ));
    }
}
