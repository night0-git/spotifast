//! Minimal auth helper stubs; Spotify OAuth PKCE runs inside `smoothied`.

pub const WEB_REDIRECT_PORT: u16 = 8989;
pub const REDIRECT_PATH: &str = "/login";

pub fn personal_redirect_uri() -> String {
    format!("http://127.0.0.1:{WEB_REDIRECT_PORT}{REDIRECT_PATH}")
}

pub fn looks_like_client_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[derive(Clone, Debug, Default)]
pub struct StoredToken {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: u64,
    pub client_id: String,
    pub redirect_uri: String,
}
