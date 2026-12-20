use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::ffi::OsString;
use std::path::Path;
use std::sync::Arc;

/// The bearer token `/query` and `/execute` require, from `FLOCI_DUCK_TOKEN` or the file
/// `FLOCI_DUCK_TOKEN_FILE` names; `None` leaves them open.
pub type Token = Option<Arc<str>>;

/// The token from `FLOCI_DUCK_TOKEN` (`variable`) or from the file `FLOCI_DUCK_TOKEN_FILE`
/// (`file`) names, `None` when neither is set. Both set is an error, as is a variable or file that
/// holds no token ([`token_from`], [`token_from_file`]).
pub fn token_from_sources(
    variable: Option<OsString>,
    file: Option<OsString>,
) -> Result<Token, String> {
    match (variable, file) {
        (Some(_), Some(_)) => Err(
            "FLOCI_DUCK_TOKEN and FLOCI_DUCK_TOKEN_FILE are both set: set only one of them"
                .to_string(),
        ),
        (variable, None) => token_from(variable),
        (None, Some(file)) => token_from_file(Path::new(&file)).map(Some),
    }
}

/// The token the file at `path` holds: its whole content, one trailing newline (`\n` or `\r\n`)
/// left out. A file that cannot be read, is not UTF-8, holds no token or holds more than one line
/// is an error rather than an open API. The error does not repeat the file's content.
pub fn token_from_file(path: &Path) -> Result<Arc<str>, String> {
    let bytes = std::fs::read(path)
        .map_err(|error| format!("FLOCI_DUCK_TOKEN_FILE cannot be read ({})", error.kind()))?;
    let text = String::from_utf8(bytes)
        .map_err(|_| "FLOCI_DUCK_TOKEN_FILE does not hold valid UTF-8".to_string())?;
    let token = text
        .strip_suffix("\r\n")
        .or_else(|| text.strip_suffix('\n'))
        .unwrap_or(&text);
    if token.trim().is_empty() {
        return Err("FLOCI_DUCK_TOKEN_FILE holds no token".to_string());
    }
    if token.contains(['\n', '\r']) {
        return Err("FLOCI_DUCK_TOKEN_FILE holds more than one line".to_string());
    }
    Ok(Arc::from(token))
}

/// The token in `FLOCI_DUCK_TOKEN`, `None` when the variable is not set. A variable that is set but
/// empty, or not UTF-8, is an error rather than an open API.
pub fn token_from(value: Option<OsString>) -> Result<Token, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    match value.into_string() {
        Ok(token) if !token.trim().is_empty() => Ok(Some(Arc::from(token))),
        Ok(_) => Err(
            "FLOCI_DUCK_TOKEN is set but empty: set a token, or unset it to leave the API open"
                .to_string(),
        ),
        Err(_) => Err("FLOCI_DUCK_TOKEN is not valid UTF-8".to_string()),
    }
}

/// Answers 401 unless the request carries `Authorization: Bearer <token>`, when a token is set.
pub async fn require_token(State(token): State<Token>, request: Request, next: Next) -> Response {
    if let Some(expected) = token.as_deref()
        && !authorized(request.headers(), expected)
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "status": "error",
                "message": "missing or invalid bearer token",
            })),
        )
            .into_response();
    }
    next.run(request).await
}

/// Whether `headers` carry `Authorization: Bearer <expected>`. The scheme name is
/// case-insensitive, as RFC 9110 has it; the token is not.
fn authorized(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
        .is_some_and(|(_, presented)| same_token(presented, expected))
}

/// Compares in time that depends on the length alone, so a wrong guess does not tell how many of
/// its leading bytes were right.
fn same_token(presented: &str, expected: &str) -> bool {
    let (presented, expected) = (presented.as_bytes(), expected.as_bytes());
    presented.len() == expected.len()
        && presented
            .iter()
            .zip(expected)
            .fold(0u8, |difference, (a, b)| difference | (a ^ b))
            == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(authorization: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(authorization) = authorization {
            headers.insert(AUTHORIZATION, authorization.parse().unwrap());
        }
        headers
    }

    #[test]
    fn test_a_token_variable_that_is_set_must_hold_a_token() {
        use std::os::unix::ffi::OsStringExt;

        assert_eq!(token_from(None), Ok(None));
        assert_eq!(
            token_from(Some(OsString::from("s3cret"))),
            Ok(Some(Arc::from("s3cret")))
        );
        for value in [
            OsString::from(""),
            OsString::from(" \t"),
            OsString::from_vec(vec![0xff, 0xfe]),
        ] {
            assert!(token_from(Some(value.clone())).is_err(), "{value:?}");
        }
    }

    /// A file in the test's own temporary directory, holding `content`.
    fn token_file(name: &str, content: &[u8]) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("floci-duck-token-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    #[test]
    fn test_a_token_file_holds_the_token_with_one_trailing_newline_left_out() {
        for (name, content) in [
            ("plain", b"s3cret".as_slice()),
            ("newline", b"s3cret\n"),
            ("crlf", b"s3cret\r\n"),
        ] {
            let path = token_file(name, content);
            assert_eq!(token_from_file(&path).as_deref(), Ok("s3cret"), "{name}");
            assert_eq!(
                token_from_sources(None, Some(path.into_os_string()))
                    .unwrap()
                    .as_deref(),
                Some("s3cret"),
                "{name}"
            );
        }
    }

    #[test]
    fn test_a_token_file_that_holds_no_token_is_an_error() {
        for (name, content) in [
            ("empty", b"".as_slice()),
            ("blank", b"  \n"),
            ("newline-only", b"\n"),
            ("two-lines", b"s3cret\nmore"),
            ("two-newlines", b"s3cret\n\n"),
            ("not-utf8", b"\xff\xfe"),
        ] {
            let error = token_from_file(&token_file(name, content)).unwrap_err();
            assert!(
                error.starts_with("FLOCI_DUCK_TOKEN_FILE"),
                "{name}: {error}"
            );
            assert!(!error.contains("s3cret"), "{name}: {error}");
        }
        let missing = std::env::temp_dir().join("floci-duck-token-no-such-file");
        assert!(
            token_from_file(&missing)
                .unwrap_err()
                .contains("cannot be read")
        );
    }

    #[test]
    fn test_the_token_variable_and_file_are_not_both_set() {
        let path = token_file("both", b"s3cret");
        let error = token_from_sources(Some(OsString::from("other")), Some(path.into_os_string()))
            .unwrap_err();
        assert!(error.contains("both set"), "{error}");
        assert_eq!(token_from_sources(None, None), Ok(None));
        assert_eq!(
            token_from_sources(Some(OsString::from("s3cret")), None)
                .unwrap()
                .as_deref(),
            Some("s3cret")
        );
    }

    #[test]
    fn test_only_the_exact_bearer_token_is_authorized() {
        assert!(authorized(&headers(Some("Bearer s3cret")), "s3cret"));
        assert!(!authorized(&headers(None), "s3cret"));
        assert!(!authorized(&headers(Some("Bearer s3cre")), "s3cret"));
        assert!(!authorized(&headers(Some("Bearer s3cret2")), "s3cret"));
        assert!(!authorized(&headers(Some("Bearer S3cret")), "s3cret"));
        assert!(authorized(&headers(Some("bearer s3cret")), "s3cret"));
        assert!(!authorized(&headers(Some("Basic s3cret")), "s3cret"));
        assert!(!authorized(&headers(Some("Bearer  s3cret")), "s3cret"));
        assert!(!authorized(&headers(Some("s3cret")), "s3cret"));
        assert!(!authorized(&headers(Some("Bearer ")), "s3cret"));
    }
}
