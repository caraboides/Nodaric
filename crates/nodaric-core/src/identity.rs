//! Node-Identität: Ed25519-Schlüssel, persistente Speicherung, Node-ID.

use std::fs;
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use ed25519_dalek::{SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};

/// Identität eines Nodes, abgeleitet von seinem Ed25519-Schlüsselpaar.
#[derive(Debug, Clone)]
pub struct NodeIdentity {
    key: SigningKey,
}

impl NodeIdentity {
    /// Erzeugt eine frische, nur im Speicher vorhandene Identität.
    pub fn generate() -> Self {
        Self {
            key: SigningKey::from_bytes(&rand_seed()),
        }
    }

    /// Liest den Seed aus `path`; erzeugt ihn mit Rechten 0600, falls die Datei fehlt.
    pub fn load_or_create(path: &Path) -> Result<Self, io::Error> {
        if path.exists() {
            let bytes = fs::read(path)?;
            let seed: [u8; 32] = bytes.try_into().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "identity.key muss 32 Bytes haben",
                )
            })?;
            return Ok(Self {
                key: SigningKey::from_bytes(&seed),
            });
        }
        let seed = rand_seed();
        write_seed_atomic(path, &seed)?;
        Ok(Self {
            key: SigningKey::from_bytes(&seed),
        })
    }

    pub fn public_key(&self) -> VerifyingKey {
        self.key.verifying_key()
    }

    pub fn node_id(&self) -> NodeId {
        NodeId::from_public_key(&self.public_key())
    }

    pub fn signing_key(&self) -> &SigningKey {
        &self.key
    }
}

/// Zufälliger 32-Byte-Seed. `getrandom` ist über ed25519-dalek ohnehin im Graph.
fn rand_seed() -> [u8; 32] {
    let mut seed = [0u8; 32];
    // getrandom 0.4: schreibt in den Puffer, panic nur bei Systemversagen.
    getrandom::fill(&mut seed).expect("kein Zufallsgenerator verfügbar");
    seed
}

/// Atomar schreiben (temp + rename) und dabei 0600 setzen.
fn write_seed_atomic(path: &Path, seed: &[u8; 32]) -> Result<(), io::Error> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("key.tmp");
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        io::Write::write_all(&mut file, seed)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    let mut perms = fs::metadata(path)?.permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o600);
    fs::set_permissions(path, perms)
}

/// Signierschlüssel des Clusters; beglaubigt Join-Tokens.
#[derive(Debug)]
pub struct ClusterKey {
    key: SigningKey,
}

impl ClusterKey {
    pub fn generate() -> Self {
        Self {
            key: SigningKey::from_bytes(&rand_seed()),
        }
    }

    pub fn from_seed(seed: [u8; 32]) -> Self {
        Self {
            key: SigningKey::from_bytes(&seed),
        }
    }

    pub fn verifying_key(&self) -> VerifyingKey {
        self.key.verifying_key()
    }

    pub fn sign(&self, message: &[u8]) -> ed25519_dalek::Signature {
        use ed25519_dalek::Signer;
        self.key.sign(message)
    }
}

/// Kurzkennung eines Nodes: erste 16 Bytes von SHA-256 über dem Public Key.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct NodeId([u8; 16]);

impl NodeId {
    /// Konstruktur aus rohen Bytes (Tests, Rekonstruktion aus Textform).
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub fn from_public_key(key: &VerifyingKey) -> Self {
        let digest = Sha256::digest(key.as_bytes());
        let mut id = [0u8; 16];
        id.copy_from_slice(&digest[..16]);
        Self(id)
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl TryFrom<String> for NodeId {
    type Error = String;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

impl From<NodeId> for String {
    fn from(id: NodeId) -> String {
        id.to_string()
    }
}

impl std::str::FromStr for NodeId {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.len() != 32 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("NodeId braucht 32 Hex-Zeichen".into());
        }
        let mut id = [0u8; 16];
        for (i, byte) in id.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|e| e.to_string())?;
        }
        Ok(Self(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_id_is_stable_hex_and_parseable() {
        let id = NodeIdentity::generate().node_id();
        let text = id.to_string();
        assert_eq!(text.len(), 32);
        assert_eq!(text.parse::<NodeId>().unwrap(), id);
    }

    #[test]
    fn identity_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.key");
        let a = NodeIdentity::load_or_create(&path).unwrap();
        let b = NodeIdentity::load_or_create(&path).unwrap();
        assert_eq!(a.node_id(), b.node_id());
        let mode =
            std::os::unix::fs::PermissionsExt::mode(&fs::metadata(&path).unwrap().permissions());
        assert_eq!(mode & 0o777, 0o600);
    }
}
