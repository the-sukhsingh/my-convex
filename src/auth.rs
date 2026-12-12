use axum::http::Uri;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{AnalyticsError, TenantContext};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Permission {
    Ingest,
    Read,
    Deploy,
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum AuthFailure {
    #[error("authentication required")]
    Unauthorized,
    #[error("credential does not grant this permission")]
    Forbidden,
}

// Do not derive Debug: a parsed configuration must not print credentials.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawConfig {
    keys: Vec<RawKey>,
    #[serde(default)]
    allowed_origins: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawKey {
    token: String,
    tenant_id: String,
    permissions: Vec<Permission>,
}

struct Key {
    digest: [u8; 32],
    tenant: TenantContext,
    ingest: bool,
    read: bool,
    deploy: bool,
}

pub struct AuthConfig {
    keys: Vec<Key>,
    allowed_origins: Vec<String>,
}

impl AuthConfig {
    pub fn from_json(json: &[u8]) -> Result<Self, AnalyticsError> {
        let invalid =
            || AnalyticsError::InvalidInput("invalid authentication configuration".into());
        if json.len() > 1_048_576 {
            return Err(invalid());
        }
        let raw: RawConfig = serde_json::from_slice(json).map_err(|_| invalid())?;
        if raw.keys.is_empty() || raw.keys.len() > 256 || raw.allowed_origins.len() > 64 {
            return Err(invalid());
        }
        for origin in &raw.allowed_origins {
            let uri: Uri = origin.parse().map_err(|_| invalid())?;
            if !matches!(uri.scheme_str(), Some("http" | "https"))
                || uri.authority().is_none()
                || origin.len() > 2048
                || format!(
                    "{}://{}",
                    uri.scheme_str().unwrap(),
                    uri.authority().unwrap()
                ) != *origin
            {
                return Err(invalid());
            }
        }
        let mut keys: Vec<Key> = Vec::new();
        for raw in raw.keys {
            if !valid_token(&raw.token) || raw.permissions.is_empty() {
                return Err(invalid());
            }
            let digest: [u8; 32] = Sha256::digest(raw.token.as_bytes()).into();
            if keys.iter().any(|key| key.digest == digest) {
                return Err(invalid());
            }
            keys.push(Key {
                digest,
                tenant: TenantContext::new(raw.tenant_id).map_err(|_| invalid())?,
                ingest: raw
                    .permissions
                    .iter()
                    .any(|p| matches!(p, Permission::Ingest)),
                read: raw
                    .permissions
                    .iter()
                    .any(|p| matches!(p, Permission::Read)),
                deploy: raw
                    .permissions
                    .iter()
                    .any(|p| matches!(p, Permission::Deploy)),
            });
        }
        Ok(Self {
            keys,
            allowed_origins: raw.allowed_origins,
        })
    }

    pub fn authenticate(
        &self,
        token: &str,
        permission: Permission,
    ) -> Result<TenantContext, AuthFailure> {
        if !valid_token(token) {
            return Err(AuthFailure::Unauthorized);
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matching = None;
        for key in &self.keys {
            if bool::from(key.digest.ct_eq(&digest)) {
                matching = Some(key);
            }
        }
        let key = matching.ok_or(AuthFailure::Unauthorized)?;
        let permitted = match permission {
            Permission::Ingest => key.ingest,
            Permission::Read => key.read,
            Permission::Deploy => key.deploy,
        };
        if !permitted {
            return Err(AuthFailure::Forbidden);
        }
        Ok(key.tenant.clone())
    }

    pub(crate) fn allows_origin(&self, origin: &str) -> bool {
        self.allowed_origins.iter().any(|allowed| allowed == origin)
    }
}

fn valid_token(token: &str) -> bool {
    (32..=256).contains(&token.len()) && token.bytes().all(|byte| (33..=126).contains(&byte))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn credentials_scope_tenants_and_permissions_without_debugging_secrets() {
        let token = "x".repeat(32);
        let config = AuthConfig::from_json(
            json!({"keys":[{"token":token,"tenantId":"one","permissions":["ingest"]}]})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        assert_eq!(
            config
                .authenticate(&token, Permission::Ingest)
                .unwrap()
                .id(),
            "one"
        );
        assert!(matches!(
            config.authenticate(&token, Permission::Read),
            Err(AuthFailure::Forbidden)
        ));
        assert!(matches!(
            config.authenticate(&"y".repeat(32), Permission::Read),
            Err(AuthFailure::Unauthorized)
        ));
    }

    #[test]
    fn malformed_duplicate_and_weak_credentials_are_rejected() {
        for value in [
            json!({"keys":[]}),
            json!({"keys":[{"token":"short","tenantId":"one","permissions":["read"]}]}),
            json!({"keys":[{"token":"x".repeat(32),"tenantId":"one","permissions":["read"]}],"allowedOrigins":["https://example.com/path"]}),
        ] {
            assert!(AuthConfig::from_json(value.to_string().as_bytes()).is_err());
        }
        let key = json!({"token":"x".repeat(32),"tenantId":"one","permissions":["read"]});
        assert!(
            AuthConfig::from_json(json!({"keys":[key.clone(),key]}).to_string().as_bytes())
                .is_err()
        );
    }
}
