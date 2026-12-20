//! The only network path out of a locked request.
//!
//! DuckDB's file system check matches the text of a path against `allowed_directories`, which is not
//! enough for URLs: httpfs takes S3 settings from the query string of an `s3://` path
//! (`s3://bucket/key?s3_endpoint=elsewhere`), so any `s3://` path can send its request to any host,
//! and an HTTP request follows redirects the check never sees. The iceberg extension's catalog client
//! is not checked at all. Once a request is locked down, its HTTP traffic goes through an [`Egress`]
//! proxy of its own, which connects only to the hosts the request may reach, and the proxy setting is
//! locked with the rest of the configuration.

use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tracing::warn;

/// The longest request head the proxy reads.
const MAX_HEAD: usize = 64 * 1024;
/// How long the proxy waits for a request head, or for all upstream connection attempts.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Leave time for a fresh connection when one TCP handshake is lost.
const CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);
/// Also bound retries when a connector reports a timeout without waiting.
const MAX_CONNECT_ATTEMPTS: usize = 10;

/// A host, in lower case, and a port.
type Destination = (String, u16);

/// The hosts and ports a request may connect to.
#[derive(Clone, Debug, Default)]
pub struct Allowed {
    hosts: HashSet<Destination>,
    /// Hosts whose subdomains are allowed as well, for virtual-hosted S3 (`bucket.endpoint`).
    parents: HashSet<Destination>,
}

impl Allowed {
    /// Allows `authority` (`host`, `host:port` or `[v6]:port`), on `default_port` when it names none.
    pub fn host(&mut self, authority: &str, default_port: u16) {
        if let Some(destination) = destination(authority, default_port) {
            self.hosts.insert(destination);
        }
    }

    /// Allows `authority` and its subdomains.
    pub fn host_and_subdomains(&mut self, authority: &str, default_port: u16) {
        if let Some(destination) = destination(authority, default_port) {
            self.hosts.insert(destination.clone());
            self.parents.insert(destination);
        }
    }

    /// Allows the host of `url`, when it is an `http://` or `https://` URL.
    pub fn url(&mut self, url: &str) {
        let (rest, port) = if let Some(rest) = strip_prefix_ignore_case(url, "http://") {
            (rest, 80)
        } else if let Some(rest) = strip_prefix_ignore_case(url, "https://") {
            (rest, 443)
        } else {
            return;
        };
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        self.host(authority, port);
    }

    fn permits(&self, (host, port): &Destination) -> bool {
        self.hosts.contains(&(host.clone(), *port))
            || self.parents.iter().any(|(parent, parent_port)| {
                parent_port == port
                    && host
                        .strip_suffix(parent.as_str())
                        .is_some_and(|label| label.ends_with('.'))
            })
    }
}

/// A forward proxy on a loopback port that relays the HTTP traffic of one request to the hosts it
/// allows, and answers 403 for any other. It stops accepting connections when dropped.
pub struct Egress {
    address: SocketAddr,
    stopping: Arc<AtomicBool>,
    acceptor: Option<JoinHandle<()>>,
}

impl Egress {
    pub fn start(allowed: Allowed) -> io::Result<Egress> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        let stopping = Arc::new(AtomicBool::new(false));
        let allowed = Arc::new(allowed);
        let acceptor = thread::Builder::new()
            .name("floci-duck-egress".to_string())
            .spawn({
                let stopping = Arc::clone(&stopping);
                move || {
                    for client in listener.incoming() {
                        if stopping.load(Ordering::SeqCst) {
                            break;
                        }
                        let Ok(client) = client else { continue };
                        let allowed = Arc::clone(&allowed);
                        let _ = thread::Builder::new()
                            .name("floci-duck-egress-relay".to_string())
                            .spawn(move || {
                                let _ = serve(client, &allowed);
                            });
                    }
                }
            })?;
        Ok(Egress {
            address,
            stopping,
            acceptor: Some(acceptor),
        })
    }

    /// The `host:port` to give DuckDB's `http_proxy` setting.
    pub fn address(&self) -> SocketAddr {
        self.address
    }
}

impl Drop for Egress {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
        // Wakes the acceptor, which then sees that it is stopping.
        let _ = TcpStream::connect_timeout(&self.address, Duration::from_secs(1));
        if let Some(acceptor) = self.acceptor.take() {
            let _ = acceptor.join();
        }
    }
}

/// One request through the proxy: a CONNECT tunnel, or a plain HTTP request in absolute form.
struct Request {
    destination: Destination,
    /// The head to send the host, or `None` for a tunnel.
    head: Option<String>,
}

impl Request {
    fn parse(head: &str) -> Option<Request> {
        let mut lines = head.split("\r\n");
        let mut words = lines.next()?.split(' ');
        let (method, target, version) = (words.next()?, words.next()?, words.next()?);
        if words.next().is_some() {
            return None;
        }
        if method.eq_ignore_ascii_case("CONNECT") {
            return Some(Request {
                destination: destination(target, 443)?,
                head: None,
            });
        }
        let rest = strip_prefix_ignore_case(target, "http://")?;
        let (authority, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
        let path = match path {
            "" => "/".to_string(),
            query if query.starts_with('?') => format!("/{query}"),
            path => path.to_string(),
        };
        let mut forward = format!("{method} {path} {version}\r\n");
        for line in lines.take_while(|line| !line.is_empty()) {
            let name = line.split(':').next().unwrap_or("").trim();
            let hop_by_hop = strip_prefix_ignore_case(name, "proxy-").is_some()
                || name.eq_ignore_ascii_case("connection")
                || name.eq_ignore_ascii_case("keep-alive");
            if !hop_by_hop {
                forward.push_str(line);
                forward.push_str("\r\n");
            }
        }
        // One request per connection, so a connection never carries a request to another host.
        forward.push_str("Connection: close\r\n\r\n");
        Some(Request {
            destination: destination(authority, 80)?,
            head: Some(forward),
        })
    }
}

fn serve(mut client: TcpStream, allowed: &Allowed) -> io::Result<()> {
    client.set_read_timeout(Some(TIMEOUT))?;
    let (head, pending) = read_head(&mut client)?;
    client.set_read_timeout(None)?;
    let Some(request) = std::str::from_utf8(&head).ok().and_then(Request::parse) else {
        return refuse(
            &mut client,
            "400 Bad Request",
            "the proxy cannot read this request",
        );
    };
    let (host, port) = &request.destination;
    if !allowed.permits(&request.destination) {
        warn!(
            "Refused a connection to {}:{} from a locked request",
            host, port
        );
        return refuse(
            &mut client,
            "403 Forbidden",
            &format!("this request may not connect to {host}:{port}"),
        );
    }
    let upstream = match connect(&request.destination) {
        Ok(upstream) => upstream,
        Err(error) => {
            return refuse(
                &mut client,
                "502 Bad Gateway",
                &format!("cannot connect to {host}:{port}: {error}"),
            );
        }
    };
    match &request.head {
        Some(head) => (&upstream).write_all(head.as_bytes())?,
        None => client.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")?,
    }
    (&upstream).write_all(&pending)?;
    relay(client, upstream);
    Ok(())
}

/// Reads up to the end of the request head, and returns the head and the bytes read past it.
fn read_head(client: &mut TcpStream) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let pending = buffer.split_off(end + 4);
            return Ok((buffer, pending));
        }
        if buffer.len() > MAX_HEAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "request head too long",
            ));
        }
        let read = client.read(&mut chunk)?;
        if read == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn connect((host, port): &Destination) -> io::Result<TcpStream> {
    let addresses: Vec<SocketAddr> = (host.as_str(), *port).to_socket_addrs()?.collect();
    connect_addresses(&addresses, TIMEOUT, TcpStream::connect_timeout)
}

fn connect_addresses(
    addresses: &[SocketAddr],
    timeout: Duration,
    mut dial: impl FnMut(&SocketAddr, Duration) -> io::Result<TcpStream>,
) -> io::Result<TcpStream> {
    let deadline = Instant::now() + timeout;
    let mut last = io::Error::new(io::ErrorKind::NotFound, "the host has no address");
    for attempt in 0..MAX_CONNECT_ATTEMPTS {
        let mut timed_out = false;
        for address in addresses {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(last);
            }
            match dial(address, remaining.min(CONNECT_ATTEMPT_TIMEOUT)) {
                Ok(stream) => return Ok(stream),
                Err(error) => {
                    timed_out |= error.kind() == io::ErrorKind::TimedOut;
                    last = error;
                }
            }
        }
        if !timed_out {
            return Err(last);
        }
        if attempt + 1 < MAX_CONNECT_ATTEMPTS && Instant::now() < deadline {
            warn!(
                completed_round = attempt + 1,
                "Retrying a timed-out upstream connection before sending request bytes"
            );
        }
    }
    Err(last)
}

/// Copies bytes both ways until the host has answered and closed its side.
fn relay(client: TcpStream, upstream: TcpStream) {
    let (Ok(mut from_client), Ok(mut to_upstream)) = (client.try_clone(), upstream.try_clone())
    else {
        return;
    };
    let uploader = thread::spawn(move || {
        let _ = io::copy(&mut from_client, &mut to_upstream);
        let _ = to_upstream.shutdown(Shutdown::Write);
    });
    let (mut from_upstream, mut to_client) = (upstream, client);
    let _ = io::copy(&mut from_upstream, &mut to_client);
    let _ = to_client.shutdown(Shutdown::Both);
    let _ = from_upstream.shutdown(Shutdown::Both);
    let _ = uploader.join();
}

fn refuse(client: &mut TcpStream, status: &str, message: &str) -> io::Result<()> {
    let message = format!("floci-duck: {message}");
    write!(
        client,
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{message}",
        message.len()
    )?;
    client.flush()
}

/// The host and port of an authority; `None` for one with user information or without a host.
fn destination(authority: &str, default_port: u16) -> Option<Destination> {
    if authority.contains('@') {
        return None;
    }
    let (host, port) = match authority.strip_prefix('[') {
        Some(rest) => {
            let (host, after) = rest.split_once(']')?;
            let port = match after {
                "" => default_port,
                after => after.strip_prefix(':')?.parse().ok()?,
            };
            (host, port)
        }
        None => match authority.split_once(':') {
            Some((host, port)) => (host, port.parse().ok()?),
            None => (authority, default_port),
        },
    };
    if host.is_empty() {
        return None;
    }
    Some((host.to_ascii_lowercase(), port))
}

fn strip_prefix_ignore_case<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    let head = text.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &text[prefix.len()..])
}

/// A loopback HTTP server for tests, outside the proxy.
#[cfg(test)]
pub mod testing {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, TcpListener};
    use std::sync::{Arc, Mutex};
    use std::thread;

    /// What every successful response carries.
    pub const BODY: &str = "a,b\n1,2\n";

    /// Answers every request with [`BODY`], or with a redirect to `redirect` for a path holding
    /// `redirect`, and keeps the heads of the requests it received.
    pub struct Origin {
        pub port: u16,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl Origin {
        pub fn start(redirect: Option<String>) -> Origin {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let port = listener.local_addr().unwrap().port();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::clone(&requests);
            thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { continue };
                    let (seen, redirect) = (Arc::clone(&seen), redirect.clone());
                    thread::spawn(move || {
                        let mut head = Vec::new();
                        let mut byte = [0u8; 1];
                        while !head.ends_with(b"\r\n\r\n") {
                            if stream.read(&mut byte).unwrap_or(0) == 0 {
                                return;
                            }
                            head.push(byte[0]);
                        }
                        let head = String::from_utf8_lossy(&head).into_owned();
                        let line = head.lines().next().unwrap_or("").to_string();
                        seen.lock().unwrap().push(head);
                        let response = match &redirect {
                            Some(to) if line.contains("redirect") => format!(
                                "HTTP/1.1 302 Found\r\nLocation: {to}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            ),
                            _ => format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"1\"\r\nLast-Modified: Mon, 14 Dec 2026 00:00:00 GMT\r\nConnection: close\r\n\r\n{}",
                                BODY.len(),
                                if line.starts_with("HEAD") { "" } else { BODY }
                            ),
                        };
                        let _ = stream.write_all(response.as_bytes());
                    });
                }
            });
            Origin { port, requests }
        }

        /// The heads of the requests received so far.
        pub fn requests(&self) -> Vec<String> {
            self.requests.lock().unwrap().clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{BODY, Origin};
    use super::*;

    /// Sends `request` through `egress` and returns the whole response.
    fn send(egress: &Egress, request: &str) -> String {
        let mut stream = TcpStream::connect(egress.address()).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    fn allowing(port: u16) -> Allowed {
        let mut allowed = Allowed::default();
        allowed.host(&format!("127.0.0.1:{port}"), 80);
        allowed
    }

    #[test]
    fn test_requests_reach_only_the_allowed_hosts() {
        let (origin, other) = (Origin::start(None), Origin::start(None));
        let egress = Egress::start(allowing(origin.port)).unwrap();

        let response = send(
            &egress,
            &format!(
                "GET http://127.0.0.1:{}/b/k?x=1 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nProxy-Connection: Keep-Alive\r\n\r\n",
                origin.port, origin.port
            ),
        );
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(response.ends_with(BODY), "{response}");
        let head = &origin.requests()[0];
        assert!(head.starts_with("GET /b/k?x=1 HTTP/1.1\r\n"), "{head}");
        assert!(head.contains("Connection: close\r\n"), "{head}");
        assert!(!head.contains("Proxy-"), "{head}");

        for request in [
            format!("GET http://127.0.0.1:{}/k HTTP/1.1\r\n\r\n", other.port),
            format!("GET http://LOCALHOST:{}/k HTTP/1.1\r\n\r\n", origin.port),
            format!("CONNECT 127.0.0.1:{} HTTP/1.1\r\n\r\n", other.port),
        ] {
            let response = send(&egress, &request);
            assert!(
                response.starts_with("HTTP/1.1 403"),
                "{request}: {response}"
            );
        }
        for request in [
            format!("GET http://u@127.0.0.1:{}/k HTTP/1.1\r\n\r\n", origin.port),
            format!("GET https://127.0.0.1:{}/k HTTP/1.1\r\n\r\n", origin.port),
            format!("GET /k HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n", origin.port),
        ] {
            let response = send(&egress, &request);
            assert!(
                response.starts_with("HTTP/1.1 400"),
                "{request}: {response}"
            );
        }
        assert!(other.requests().is_empty());
        assert_eq!(origin.requests().len(), 1);
    }

    #[test]
    fn test_a_tunnel_reaches_only_an_allowed_host() {
        let origin = Origin::start(None);
        let egress = Egress::start(allowing(origin.port)).unwrap();
        let mut stream = TcpStream::connect(egress.address()).unwrap();
        stream
            .write_all(format!("CONNECT 127.0.0.1:{} HTTP/1.1\r\n\r\n", origin.port).as_bytes())
            .unwrap();
        let mut established = [0u8; 39];
        stream.read_exact(&mut established).unwrap();
        assert_eq!(&established, b"HTTP/1.1 200 Connection established\r\n\r\n");
        stream.write_all(b"GET /t HTTP/1.1\r\n\r\n").unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.ends_with(BODY), "{response}");
        assert!(origin.requests()[0].starts_with("GET /t "));
    }

    #[test]
    fn test_allowed_hosts_match_exactly_or_as_subdomains() {
        let mut allowed = Allowed::default();
        allowed.host_and_subdomains("Floci:4566", 80);
        allowed.url("https://staging.example/files/");
        allowed.url("HTTP://[::1]:8080/x");
        allowed.url("s3://bucket/");
        let permits = |host: &str, port: u16| allowed.permits(&(host.to_string(), port));
        assert!(permits("floci", 4566));
        assert!(permits("bucket.floci", 4566));
        assert!(!permits("bucket.floci", 80));
        assert!(!permits("evilfloci", 4566));
        assert!(!permits("floci.evil", 4566));
        assert!(permits("staging.example", 443));
        assert!(!permits("staging.example", 80));
        assert!(!permits("sub.staging.example", 443));
        assert!(permits("::1", 8080));
        assert!(!permits("bucket", 80));
    }
    #[test]
    fn timed_out_connection_is_retried_before_the_request_is_sent() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let received = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).unwrap();
            bytes
        });
        let mut calls = 0;
        let mut stream = connect_addresses(&[address], TIMEOUT, |candidate, timeout| {
            calls += 1;
            assert_eq!(*candidate, address);
            assert!(timeout <= CONNECT_ATTEMPT_TIMEOUT);
            if calls == 1 {
                Err(io::ErrorKind::TimedOut.into())
            } else {
                TcpStream::connect_timeout(candidate, timeout)
            }
        })
        .expect("a fresh connection should recover the timed-out handshake");
        stream.write_all(b"one request").unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        assert_eq!(received.join().unwrap(), b"one request");
        assert_eq!(calls, 2);
    }

    #[test]
    fn a_refused_address_does_not_hide_an_earlier_retryable_timeout() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let refused = SocketAddr::from(([127, 0, 0, 2], address.port()));
        let mut tried = Vec::new();
        let stream = connect_addresses(&[address, refused], TIMEOUT, |candidate, timeout| {
            tried.push(*candidate);
            match tried.len() {
                1 => Err(io::ErrorKind::TimedOut.into()),
                2 => Err(io::ErrorKind::ConnectionRefused.into()),
                _ => TcpStream::connect_timeout(candidate, timeout),
            }
        })
        .expect("the timed-out address should get a fresh connection attempt");
        drop(stream);
        assert_eq!(tried, vec![address, refused, address]);
    }

    #[test]
    fn connection_refusals_are_not_retried() {
        let address = SocketAddr::from(([127, 0, 0, 1], 1));
        let mut calls = 0;
        let error = connect_addresses(&[address], TIMEOUT, |_, _| {
            calls += 1;
            Err(io::ErrorKind::ConnectionRefused.into())
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        assert_eq!(calls, 1);
    }

    #[test]
    fn immediately_reported_timeouts_have_a_bounded_number_of_attempts() {
        let address = SocketAddr::from(([127, 0, 0, 1], 1));
        let mut calls = 0;
        let error = connect_addresses(&[address], TIMEOUT, |_, timeout| {
            calls += 1;
            assert!(!timeout.is_zero());
            Err(io::ErrorKind::TimedOut.into())
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            calls <= 10,
            "a fast timeout must not cause an unbounded retry loop"
        );
    }

    #[test]
    fn connection_attempts_share_one_deadline() {
        let addresses = [SocketAddr::from(([127, 0, 0, 1], 1)); 20];
        let budget = Duration::from_millis(10);
        let mut calls = 0;
        let error = connect_addresses(&addresses, budget, |_, remaining| {
            calls += 1;
            thread::sleep(remaining);
            Err(io::ErrorKind::TimedOut.into())
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(calls, 1, "the first call used the entire shared deadline");
    }
}
