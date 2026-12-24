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

/// The most a token file may hold: a token and its newline, with room to spare.
const MAX_TOKEN_FILE_BYTES: u64 = 4096;

/// The token the file at `path` holds: its whole content, one trailing newline (`\n` or `\r\n`)
/// left out. A path that is not a regular file once symlinks are followed (a FIFO, a device), a
/// file larger than [`MAX_TOKEN_FILE_BYTES`], one that cannot be read, is not UTF-8, holds no
/// token, holds more than one line or holds a token a `Bearer` header cannot carry
/// ([`presentable`]) is an error rather than an open API. The error does not repeat the file's
/// content.
pub fn token_from_file(path: &Path) -> Result<Arc<str>, String> {
    use std::io::Read;

    let cannot_read =
        |error: std::io::Error| format!("FLOCI_DUCK_TOKEN_FILE cannot be read ({})", error.kind());
    // Checked before opening it: opening a FIFO with no writer would wait.
    if !std::fs::metadata(path).map_err(cannot_read)?.is_file() {
        return Err("FLOCI_DUCK_TOKEN_FILE is not a regular file".to_string());
    }
    let file = std::fs::File::open(path).map_err(cannot_read)?;
    if !file.metadata().map_err(cannot_read)?.is_file() {
        return Err("FLOCI_DUCK_TOKEN_FILE is not a regular file".to_string());
    }
    let mut bytes = Vec::new();
    file.take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(cannot_read)?;
    if bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        return Err(format!(
            "FLOCI_DUCK_TOKEN_FILE is larger than {MAX_TOKEN_FILE_BYTES} bytes"
        ));
    }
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
    if !presentable(token) {
        return Err(UNPRESENTABLE.replace("{source}", "FLOCI_DUCK_TOKEN_FILE"));
    }
    Ok(Arc::from(token))
}

/// Why a token that no request could present is refused, for `{source}`.
const UNPRESENTABLE: &str = "{source} holds a token an Authorization header cannot carry: use \
     printable ASCII, with no space or tab at its end";

/// Whether a request can present `token` in `Authorization: Bearer <token>`: printable ASCII,
/// spaces and tabs allowed inside it and at its start, as [`authorized`] reads the header (a header
/// value that is not visible ASCII is never compared; the first space after `Bearer` is the
/// separator, so a token's leading spaces and tabs follow it, while a value ending in a space or tab
/// arrives without it). A token with a NUL or any non-ASCII character would let floci-duck start and
/// then answer every request with 401.
fn presentable(token: &str) -> bool {
    token
        .bytes()
        .all(|byte| byte == b' ' || byte == b'\t' || (0x21..=0x7e).contains(&byte))
        && token.trim_end_matches([' ', '\t']) == token
}

/// The token in `FLOCI_DUCK_TOKEN`, `None` when the variable is not set. A variable that is set but
/// empty, not UTF-8 or holding a token a `Bearer` header cannot carry ([`presentable`]) is an error
/// rather than an open API.
pub fn token_from(value: Option<OsString>) -> Result<Token, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    match value.into_string() {
        Ok(token) if token.trim().is_empty() => Err(
            "FLOCI_DUCK_TOKEN is set but empty: set a token, or unset it to leave the API open"
                .to_string(),
        ),
        Ok(token) if !presentable(&token) => {
            Err(UNPRESENTABLE.replace("{source}", "FLOCI_DUCK_TOKEN"))
        }
        Ok(token) => Ok(Some(Arc::from(token))),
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

    /// A directory of the test's own, private to this user, removed when dropped. Made under a name
    /// no other test or process uses, and refused if that name exists, so no one else's directory
    /// or symlink is written through.
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new() -> TempDir {
            use std::os::unix::fs::DirBuilderExt;
            use std::sync::atomic::{AtomicUsize, Ordering};

            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos();
            let dir = std::env::temp_dir().join(format!(
                "floci-duck-token-{}-{nanos:08x}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            ));
            std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
            TempDir(dir)
        }

        /// A file in this directory, holding `content`.
        fn file(&self, name: &str, content: &[u8]) -> std::path::PathBuf {
            let path = self.0.join(name);
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .and_then(|mut file| std::io::Write::write_all(&mut file, content))
                .unwrap();
            path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn test_a_token_file_holds_the_token_with_one_trailing_newline_left_out() {
        let dir = TempDir::new();
        for (name, content) in [
            ("plain", b"s3cret".as_slice()),
            ("newline", b"s3cret\n"),
            ("crlf", b"s3cret\r\n"),
        ] {
            let path = dir.file(name, content);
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
        let dir = TempDir::new();
        let oversized = [b'a'; MAX_TOKEN_FILE_BYTES as usize + 1];
        for (name, content) in [
            ("empty", b"".as_slice()),
            ("blank", b"  \n"),
            ("newline-only", b"\n"),
            ("two-lines", b"s3cret\nmore"),
            ("two-newlines", b"s3cret\n\n"),
            ("not-utf8", b"\xff\xfe"),
            ("nul", b"s3c\0ret"),
            ("non-ascii", "s3cr\u{e9}t".as_bytes()),
            ("trailing-tab", b"s3cret\t\n"),
            ("oversized", oversized.as_slice()),
        ] {
            let error = token_from_file(&dir.file(name, content)).unwrap_err();
            assert!(
                error.starts_with("FLOCI_DUCK_TOKEN_FILE"),
                "{name}: {error}"
            );
            assert!(!error.contains("s3c"), "{name}: {error}");
        }
        let largest = [b'a'; MAX_TOKEN_FILE_BYTES as usize];
        assert_eq!(
            token_from_file(&dir.file("largest", &largest)).map(|token| token.len()),
            Ok(largest.len())
        );
        assert!(
            token_from_file(&dir.0.join("no-such-file"))
                .unwrap_err()
                .contains("cannot be read")
        );
    }

    /// A FIFO would make the read wait for a writer, and a directory or device is no token file:
    /// each is refused before it is opened.
    #[test]
    fn test_a_token_file_that_is_not_a_regular_file_is_an_error() {
        let dir = TempDir::new();
        let fifo = dir.0.join("fifo");
        let made = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(made.success());
        for path in [fifo.as_path(), dir.0.as_path(), Path::new("/dev/zero")] {
            assert_eq!(
                token_from_file(path).unwrap_err(),
                "FLOCI_DUCK_TOKEN_FILE is not a regular file",
                "{path:?}"
            );
        }
        let link = dir.0.join("link");
        std::os::unix::fs::symlink(dir.file("target", b"s3cret\n"), &link).unwrap();
        assert_eq!(token_from_file(&link).as_deref(), Ok("s3cret"));
    }

    #[test]
    fn test_a_token_variable_a_bearer_header_cannot_carry_is_an_error() {
        for value in ["s3c\0ret", "s3cr\u{e9}t", "s3cret ", "s3cret\t"] {
            let error = token_from(Some(OsString::from(value))).unwrap_err();
            assert!(error.starts_with("FLOCI_DUCK_TOKEN "), "{value:?}: {error}");
            assert!(!error.contains("s3c"), "{value:?}: {error}");
        }
        assert_eq!(
            token_from(Some(OsString::from("s3 cr\tet"))),
            Ok(Some(Arc::from("s3 cr\tet")))
        );
        assert!(authorized(&headers(Some("Bearer s3 cr\tet")), "s3 cr\tet"));
    }

    /// The first space after `Bearer` is the separator, so a token's own leading spaces and tabs are
    /// presented after it, and a token that starts with one is as usable as it was before tokens were
    /// checked.
    #[test]
    fn test_a_token_starting_with_a_space_or_tab_is_kept_and_presented_after_the_separator() {
        for token in [" s3cret", "\ts3cret", "  s3 cret"] {
            assert_eq!(
                token_from(Some(OsString::from(token))),
                Ok(Some(Arc::from(token))),
                "{token:?}"
            );
            let header = format!("Bearer {token}");
            assert!(
                authorized(&headers(Some(header.as_str())), token),
                "{token:?}"
            );
            assert!(
                !authorized(&headers(Some(header.as_str())), token.trim_start()),
                "{token:?}"
            );
        }
        let dir = TempDir::new();
        assert_eq!(
            token_from_file(&dir.file("leading-space", b" s3cret\n")).as_deref(),
            Ok(" s3cret")
        );
    }

    #[test]
    fn test_the_token_variable_and_file_are_not_both_set() {
        let dir = TempDir::new();
        let path = dir.file("both", b"s3cret");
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
