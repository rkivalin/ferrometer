//! A server on `127.0.0.1` for the tests of the HTTP clients, in place of a
//! receiver, of Loki or of an endpoint to scrape, and an address there that
//! refuses connections.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

use tokio::net::TcpSocket;

/// A request whose head is read and whose body is not. Its connection is
/// open for as long as the request is held.
pub struct Request {
    headers: Vec<String>,
    stream: BufReader<TcpStream>,
}

impl Request {
    fn read(stream: TcpStream) -> Option<Self> {
        let mut stream = BufReader::new(stream);
        let mut head = (&mut stream)
            .lines()
            .map_while(Result::ok)
            .take_while(|line| !line.is_empty());
        head.next()?;
        let headers = head.collect();
        Some(Self { headers, stream })
    }

    /// The value of the header `name`, which is given in lower case.
    pub fn header(&self, name: &str) -> Option<&str> {
        let headers = self.headers.iter().filter_map(|line| line.split_once(':'));
        headers
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
            .next()
    }

    /// Reads the body to its end, and gives none if the client ends the
    /// request before it.
    pub fn body(&mut self) -> Option<Vec<u8>> {
        let mut body = Vec::new();
        if self.header("transfer-encoding") == Some("chunked") {
            loop {
                let mut size = String::new();
                self.stream.read_line(&mut size).ok()?;
                let size = usize::from_str_radix(size.trim(), 16).ok()?;
                let start = body.len();
                body.resize(start + size, 0);
                self.stream.read_exact(&mut body[start..]).ok()?;
                self.stream.read_line(&mut String::new()).ok()?;
                if size == 0 {
                    break;
                }
            }
        } else if let Some(length) = self.header("content-length") {
            body.resize(length.parse().ok()?, 0);
            self.stream.read_exact(&mut body).ok()?;
        }
        Some(body)
    }

    /// Answers with `status`, such as `503 Service Unavailable`, the lines
    /// of `headers`, each with its `\r\n`, and `body`. A client can miss the
    /// answer to a request that is dropped with its body unread.
    pub fn answer(&mut self, status: &str, headers: &str, body: &str) {
        let length = body.len();
        self.write(&format!(
            "HTTP/1.1 {status}\r\n{headers}Content-Length: {length}\r\n\
             Connection: close\r\n\r\n{body}"
        ));
    }

    /// Writes `text` to the connection as it is.
    pub fn write(&mut self, text: &str) {
        let _ = self.stream.get_mut().write_all(text.as_bytes());
    }
}

/// Serves with `answer`, which gets one request of each connection, one
/// after another, and gives the URL of the server, without a path.
pub fn serve(mut answer: impl FnMut(Request) + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            if let Some(request) = Request::read(stream) {
                answer(request);
            }
        }
    });
    url
}

/// Gives a URL, without a path, whose address refuses connections for as
/// long as the socket beside it is held. The socket is bound and doesn't
/// listen: a port that is free instead can be given to the server of another
/// test, which then gets the requests.
pub fn refuse() -> (String, TcpSocket) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    (url, socket)
}

/// Asserts that `log`, what a client logs whose URL has the password
/// `hunter2` in its user information and the token `s3cr3t` in its query,
/// has neither, and that it has the lines of the client's library.
pub fn assert_has_no_credentials(log: &str) {
    assert!(
        log.contains("starting new connection"),
        "reqwest's lines are missing:\n{log}"
    );
    for secret in ["hunter2", "s3cr3t"] {
        assert!(!log.contains(secret), "{secret} is in the log:\n{log}");
    }
}
