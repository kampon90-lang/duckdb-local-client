use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, Uri, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use rust_embed::RustEmbed;

use crate::state::AppState;

pub const COOKIE_NAME: &str = "duck_ui_token";

#[derive(RustEmbed)]
#[folder = "web/"]
struct Assets;

pub fn generate_session_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).expect("ไม่สามารถสร้าง random session token ได้");
    let mut hex = String::with_capacity(64);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_allowed_host(headers: &HeaderMap, port: u16) -> bool {
    let Some(raw) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let host = raw.trim();
    host == format!("127.0.0.1:{port}") || host.eq_ignore_ascii_case(&format!("localhost:{port}"))
}

fn is_allowed_origin(headers: &HeaderMap, port: u16) -> bool {
    let Some(raw) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = raw.to_str() else {
        return false;
    };
    let origin = origin.trim();
    origin.eq_ignore_ascii_case(&format!("http://127.0.0.1:{port}"))
        || origin.eq_ignore_ascii_case(&format!("http://localhost:{port}"))
}

fn extract_cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    for val in headers.get_all(header::COOKIE) {
        let Ok(s) = val.to_str() else {
            continue;
        };
        for pair in s.split(';') {
            let trimmed = pair.trim();
            if let Some((_, v)) = trimmed.split_once('=').filter(|(k, _)| k.trim() == name) {
                return Some(v.trim());
            }
        }
    }
    None
}

fn extract_query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    let q = query?;
    for pair in q.split('&') {
        if let Some((_, v)) = pair.split_once('=').filter(|(k, _)| *k == key) {
            return Some(v);
        }
    }
    None
}

fn has_valid_cookie(headers: &HeaderMap, expected_token: &str) -> bool {
    extract_cookie(headers, COOKIE_NAME)
        .is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected_token.as_bytes()))
}

fn forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        [(header::CACHE_CONTROL, "no-store")],
        "Forbidden",
    )
        .into_response()
}

pub async fn auth_middleware(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    if !is_allowed_host(headers, state.bound_port)
        || !is_allowed_origin(headers, state.bound_port)
        || !has_valid_cookie(headers, &state.session_token)
    {
        return forbidden();
    }

    let mut resp = next.run(req).await;
    resp.headers_mut().insert(
        header::HeaderName::from_static("cross-origin-resource-policy"),
        HeaderValue::from_static("same-origin"),
    );
    resp
}

pub async fn static_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    if !is_allowed_host(&headers, state.bound_port) {
        return forbidden();
    }

    let raw_path = uri.path().trim_start_matches('/');
    let is_index = raw_path.is_empty() || raw_path.eq_ignore_ascii_case("index.html");

    if is_index {
        let has_valid_query_token = extract_query_param(uri.query(), "token")
            .is_some_and(|tok| constant_time_eq(tok.as_bytes(), state.session_token.as_bytes()));
        if has_valid_query_token {
            let cookie_val = format!(
                "{COOKIE_NAME}={}; HttpOnly; SameSite=Strict; Path=/",
                state.session_token
            );
            let mut resp = (StatusCode::SEE_OTHER, [(header::LOCATION, "/")]).into_response();
            if let Ok(hv) = HeaderValue::from_str(&cookie_val) {
                resp.headers_mut().insert(header::SET_COOKIE, hv);
            }
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            return resp;
        }

        if !has_valid_cookie(&headers, &state.session_token) {
            return forbidden();
        }
    }

    let asset_path = if raw_path.is_empty() {
        "index.html"
    } else {
        raw_path
    };

    match Assets::get(asset_path) {
        Some(content) => {
            let mime = mime_guess::from_path(asset_path)
                .first_or_octet_stream()
                .as_ref()
                .to_string();
            let mut resp = ([(header::CONTENT_TYPE, mime)], content.data).into_response();
            resp.headers_mut().insert(
                header::HeaderName::from_static("cross-origin-resource-policy"),
                HeaderValue::from_static("same-origin"),
            );
            if is_index {
                resp.headers_mut()
                    .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            }
            resp
        }
        None => (StatusCode::NOT_FOUND, "404 Not Found").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_is_64_hex_chars_and_unique() {
        let t1 = generate_session_token();
        let t2 = generate_session_token();
        assert_eq!(t1.len(), 64);
        assert!(t1.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(t1, t2);
    }

    #[test]
    fn constant_time_compare_works() {
        assert!(constant_time_eq(b"secret123", b"secret123"));
        assert!(!constant_time_eq(b"secret123", b"secret124"));
        assert!(!constant_time_eq(b"secret", b"secret123"));
    }

    #[test]
    fn host_and_origin_validation() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, HeaderValue::from_static("127.0.0.1:42130"));
        assert!(is_allowed_host(&h, 42130));
        assert!(!is_allowed_host(&h, 9999));

        h.insert(header::HOST, HeaderValue::from_static("localhost:42130"));
        assert!(is_allowed_host(&h, 42130));

        h.insert(header::HOST, HeaderValue::from_static("evil.example.com"));
        assert!(!is_allowed_host(&h, 42130));

        let mut o = HeaderMap::new();
        assert!(is_allowed_origin(&o, 42130));
        o.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:42130"),
        );
        assert!(is_allowed_origin(&o, 42130));
        o.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example.com"),
        );
        assert!(!is_allowed_origin(&o, 42130));
    }
}
