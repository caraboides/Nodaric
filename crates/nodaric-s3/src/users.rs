//! S3-Benutzer (Access Key + Secret Key) und ihre Verwaltungshelfer.
//!
//! Das Secret liegt im Klartext im Config-State-Manager (dokumentierte
//! Vertrauensdomaene wie das raft-secret; IAM/Policy ist ein Non-Goal von
//! Plan 3). Ledger-Regel: kein Secret in Logs oder Status — die Liste zeigt
//! deshalb nur Access Keys mit konstanter Maskierung.

use std::collections::BTreeMap;

/// Ein S3-Benutzer. Erzeugte Form (AWS-kompatibel): 20 Zeichen Access Key,
/// 40 Zeichen Secret, beide Grossbuchstaben + Ziffern.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct S3User {
    pub access_key: String,
    pub secret: String,
}

const ACCESS_KEY_LEN: usize = 20;
const SECRET_LEN: usize = 40;
/// Alphabet fuer erzeugte Schluessel: Grossbuchstaben + Ziffern (36 Zeichen).
const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

/// Ein Zufallszeichen ohne Modulo-Bias: Bytes >= 252 (= 36 * 7) werden
/// verworfen und neu gezogen.
fn random_char() -> char {
    let mut b = [0u8; 1];
    loop {
        // getrandom 0.4: schreibt in den Puffer, panic nur bei Systemversagen
        // — derselbe OS-Zufallspfad wie `cluster keygen` (nodaric-core).
        getrandom::fill(&mut b).expect("kein Zufallsgenerator verfügbar");
        if b[0] < 252 {
            break;
        }
    }
    ALPHABET[(b[0] % ALPHABET.len() as u8) as usize] as char
}

fn random_string(len: usize) -> String {
    (0..len).map(|_| random_char()).collect()
}

/// Erzeugt einen frischen S3-Benutzer mit OS-Zufall (20/40 Zeichen).
pub fn generate_user() -> S3User {
    S3User {
        access_key: random_string(ACCESS_KEY_LEN),
        secret: random_string(SECRET_LEN),
    }
}

/// Zeichenregel fuer benutzer-gewaelte Access Keys (Plan 5, Task 9):
/// ASCII-Alphanumerics (`a-z`, `A-Z`, `0-9`), nicht leer. Ein `/` waere
/// ein Fail-Closed-Footgun: `parse_authorization` zerlegt den Credential-
/// Scope an `/` und verlangt genau 5 Teile — ein Key mit `/` verschiebt
/// die Scope-Teile, und dieser Key koennte NIE authentifizieren. Erzeugte
/// Keys (Grossbuchstaben + Ziffern) liegen immer in diesem Set; Klein-
/// buchstaben sind fuer benutzer-gewaelte Keys erlaubt (Akzeptanz-Anker
/// `s3_clients.sh` nutzt z. B. "acceptance").
pub fn valid_access_key(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Suche nach Access Key (Lesepfad der Verifizierung, Task 10).
pub fn lookup<'a>(users: &'a BTreeMap<String, S3User>, access_key: &str) -> Option<&'a S3User> {
    users.get(access_key)
}

/// Maskierte Secret-Anzeige fuer Listen/Status: konstante Maske, leaks weder
/// Laenge noch Inhalt (Ledger-Regel: kein Secret in Logs/Status).
pub fn masked_secret() -> &'static str {
    "********"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_user_form_und_zufaelligkeit() {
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
                "Kollision nach {} Nutzer",
                keys.len()
            );
        }
    }

    /// Plan 5 Task 9: charset-Grenze fuer benutzer-gewaelte Keys —
    /// `/` ist der Footgun-Fall, Leerzeichen/Sonderzeichen/Non-ASCII
    /// faelen ebenfalls durch; Kleinbuchstaben sind erlaubt.
    #[test]
    fn access_key_zeichen_charset() {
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
    fn lookup_und_maskierung() {
        let mut users = BTreeMap::new();
        let u = S3User {
            access_key: "AK".repeat(10),
            secret: "S".repeat(40),
        };
        users.insert(u.access_key.clone(), u);
        assert!(lookup(&users, &"AK".repeat(10)).is_some());
        assert!(lookup(&users, "FEHLT").is_none());
        // Konstante Maske — kein Laengen-/Inhalts-Leck.
        assert_eq!(masked_secret(), "********");
    }
}
