use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::ffi::OsString;
use std::sync::Arc;

/// The bearer token `/query` and `/execute` require, from `FLOCI_DUCK_TOKEN`; `None` leaves them
/// open.
pub type Token = Option<Arc<str>>;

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
