use async_channel::{Receiver, Sender, unbounded};
use futures::StreamExt;
use stratum_core::sv1_api::json_rpc;
use tokio::{
    io::{AsyncWriteExt, BufReader, BufWriter},
    net::TcpStream,
};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    sync::CancellationToken,
};
use tracing::{error, trace, warn};

/// Represents a connection between two roles communicating using SV1 protocol.
///
/// This struct can be used to read and write messages to the other side of the connection.  The
/// channel is unidirectional, i.e., each [`ConnectionSV1`] instance handles the connection either
/// from the upstream perspective or the downstream perspective. In order to communicate in both
/// directions, you will need two instances of this struct.
///
/// Messages are exchanged as plaintext newline-delimited JSON-RPC over TCP, with no encryption or
/// authentication. Anyone on the network path can read them, including `mining.authorize`
/// credentials, and an on-path peer can modify them, so only use it on networks you trust.
#[derive(Debug)]
pub struct ConnectionSV1 {
    receiver: Receiver<json_rpc::Message>,
    sender: Sender<json_rpc::Message>,
}

struct ConnectionState {
    receiver_outgoing: Receiver<json_rpc::Message>,
    sender_outgoing: Sender<json_rpc::Message>,
    receiver_incoming: Receiver<json_rpc::Message>,
    sender_incoming: Sender<json_rpc::Message>,
}

impl ConnectionState {
    fn new(
        receiver_outgoing: Receiver<json_rpc::Message>,
        sender_outgoing: Sender<json_rpc::Message>,
        receiver_incoming: Receiver<json_rpc::Message>,
        sender_incoming: Sender<json_rpc::Message>,
    ) -> Self {
        Self {
            receiver_incoming,
            receiver_outgoing,
            sender_incoming,
            sender_outgoing,
        }
    }

    fn close(&self) {
        self.receiver_incoming.close();
        self.receiver_outgoing.close();
        self.sender_incoming.close();
        self.sender_outgoing.close();
    }
}

const MAX_LINE_LENGTH: usize = 1 << 16;

/// Limits applied to the lines read from the other side of a [`ConnectionSV1`].
///
/// A line is decoded into a `serde_json::Value` tree that can be many times larger than the
/// line, and stays in memory until the message is handled. A peer that cannot be trusted, such
/// as a miner connecting to a proxy, should therefore be read with
/// [`Sv1ReadLimits::untrusted_peer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Sv1ReadLimits {
    /// Longest line accepted; a longer one closes the connection.
    pub max_line_length: usize,
    /// Most JSON structural characters (`[`, `{`, `,`, `:` outside strings) a line may contain
    /// before it is decoded; a denser line closes the connection. `None` disables the check.
    pub max_structural_tokens: Option<usize>,
}

impl Default for Sv1ReadLimits {
    fn default() -> Self {
        Self {
            max_line_length: MAX_LINE_LENGTH,
            max_structural_tokens: None,
        }
    }
}

impl Sv1ReadLimits {
    /// Limits for lines from a peer that cannot be trusted. Requests sent by SV1 clients are well
    /// below both: a mining.configure carrying every extension, `info.*` included, is about 400
    /// bytes and 26 structural characters, a mining.submit 12. Within these limits a line
    /// decodes to a few tens of KB at most.
    pub const fn untrusted_peer() -> Self {
        Self {
            max_line_length: 4 * 1024,
            max_structural_tokens: Some(64),
        }
    }
}

// Whether `line` holds more than `budget` JSON structural characters outside of strings.
fn exceeds_structural_tokens(line: &str, budget: usize) -> bool {
    let mut count = 0;
    let mut in_string = false;
    let mut escaped = false;
    for byte in line.bytes() {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' | b',' | b':' => {
                count += 1;
                if count > budget {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

impl ConnectionSV1 {
    pub async fn new(stream: TcpStream, cancellation_token: CancellationToken) -> Self {
        Self::new_with_limits(stream, cancellation_token, Sv1ReadLimits::default()).await
    }

    /// Like [`ConnectionSV1::new`], reading with the given [`Sv1ReadLimits`].
    pub async fn new_with_limits(
        stream: TcpStream,
        cancellation_token: CancellationToken,
        limits: Sv1ReadLimits,
    ) -> Self {
        let peer = stream.peer_addr().ok();
        let (read_half, write_half) = stream.into_split();
        let (sender_incoming, receiver_incoming) = unbounded();
        let (sender_outgoing, receiver_outgoing) = unbounded();

        let buffer_read_half = BufReader::new(read_half);
        let buffer_write_half = BufWriter::new(write_half);

        let connection_state = ConnectionState::new(
            receiver_outgoing.clone(),
            sender_outgoing.clone(),
            receiver_incoming.clone(),
            sender_incoming.clone(),
        );

        tokio::spawn(async move {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    trace!("ConnectionSV1: received cancellation signal.");
                    connection_state.close();
                }
                _ = Self::run_reader(buffer_read_half, sender_incoming.clone(), limits, peer) => {
                    trace!("Reader task exited. Closing writer sender.");
                    connection_state.close();
                }
                _ = Self::run_writer(buffer_write_half, receiver_outgoing.clone()) => {
                    trace!("Writer task exited. Closing reader sender.");
                    connection_state.close();
                }
            }
        });

        Self {
            receiver: receiver_incoming,
            sender: sender_outgoing,
        }
    }

    async fn run_reader(
        reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
        sender: Sender<json_rpc::Message>,
        limits: Sv1ReadLimits,
        peer: Option<std::net::SocketAddr>,
    ) {
        let mut lines = FramedRead::new(
            reader,
            LinesCodec::new_with_max_length(limits.max_line_length),
        );
        while let Some(result) = lines.next().await {
            match result {
                Ok(line)
                    if limits
                        .max_structural_tokens
                        .is_some_and(|budget| exceeds_structural_tokens(&line, budget)) =>
                {
                    warn!(
                        ?peer,
                        line_length = line.len(),
                        "Closing SV1 connection: line has too many JSON structural characters"
                    );
                    break;
                }
                Ok(line) => match serde_json::from_str::<json_rpc::Message>(&line) {
                    Ok(msg) => {
                        // + 1: the newline LinesCodec strips.
                        crate::traffic::record_sv1(
                            crate::traffic::Direction::In,
                            sv1_kind(&msg),
                            line.len() + 1,
                        );
                        if sender.send(msg).await.is_err() {
                            warn!("Receiver dropped, stopping reader");
                            break;
                        }
                    }
                    Err(e) => {
                        error!("Failed to deserialize message: {e:?}");
                    }
                },
                Err(e) => {
                    error!(?peer, "Error reading from stream: {e:?}");
                    break;
                }
            }
        }
    }

    async fn run_writer(
        mut writer: BufWriter<tokio::net::tcp::OwnedWriteHalf>,
        receiver: Receiver<json_rpc::Message>,
    ) {
        while let Ok(msg) = receiver.recv().await {
            match serde_json::to_string(&msg) {
                Ok(line) => {
                    let data = format!("{line}\n");
                    if writer.write_all(data.as_bytes()).await.is_err() {
                        error!("Failed to write to stream");
                        break;
                    }
                    crate::traffic::record_sv1(
                        crate::traffic::Direction::Out,
                        sv1_kind(&msg),
                        data.len(),
                    );
                    if writer.flush().await.is_err() {
                        error!("Failed to flush writer.");
                        break;
                    }
                }
                Err(e) => {
                    error!("Failed to serialize message: {e:?}");
                    break;
                }
            }
        }
    }

    /// Send a message to the other side of the connection.
    pub async fn send(&self, msg: json_rpc::Message) -> bool {
        self.sender.send(msg).await.is_ok()
    }

    /// Receive a message from the other side of the connection.
    pub async fn receive(&self) -> Option<json_rpc::Message> {
        self.receiver.recv().await.ok()
    }

    /// Get a clone of the receiver channel.
    pub fn receiver(&self) -> Receiver<json_rpc::Message> {
        self.receiver.clone()
    }

    /// Get a clone of the sender channel.
    pub fn sender(&self) -> Sender<json_rpc::Message> {
        self.sender.clone()
    }
}

fn sv1_kind(msg: &json_rpc::Message) -> usize {
    crate::traffic::sv1_kind(match msg {
        json_rpc::Message::StandardRequest(r) => Some(&r.method),
        json_rpc::Message::Notification(n) => Some(&n.method),
        json_rpc::Message::OkResponse(_) | json_rpc::Message::ErrorResponse(_) => None,
    })
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn test_sv1_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let downstream_stream = TcpStream::connect(addr).await.unwrap();
        let (upstream_stream, _) = listener.accept().await.unwrap();

        let upstream_connection =
            ConnectionSV1::new(upstream_stream, CancellationToken::new()).await;
        let downstream_connection =
            ConnectionSV1::new(downstream_stream, CancellationToken::new()).await;
        let message = json_rpc::Message::StandardRequest(json_rpc::StandardRequest {
            id: 1,
            method: "test".to_string(),
            params: serde_json::Value::Null,
        });
        assert!(downstream_connection.send(message).await);
        let received_on_upstream = upstream_connection.receive().await.unwrap();
        match received_on_upstream {
            json_rpc::Message::StandardRequest(received) => {
                assert_eq!(received.id, 1);
                assert_eq!(received.method, "test".to_string());
                assert_eq!(received.params, serde_json::Value::Null);
            }
            _ => {
                panic!("Unexpected message type");
            }
        }
        let upstream_response = json_rpc::Message::OkResponse(json_rpc::Response {
            id: 1,
            result: serde_json::Value::String("response".to_string()),
            error: None,
        });
        assert!(upstream_connection.send(upstream_response).await);
        let received_upstream = downstream_connection.receive().await.unwrap();
        match received_upstream {
            json_rpc::Message::OkResponse(received) => {
                assert_eq!(received.id, 1);
                assert_eq!(
                    received.result,
                    serde_json::Value::String("response".to_string())
                );
            }
            _ => {
                panic!("Unexpected message type");
            }
        }
    }
}

#[cfg(test)]
mod limits_tests {
    use tokio::{io::AsyncReadExt, net::TcpListener};

    use super::*;

    // Lines as sent by SV1 miners and proxies, including every mining.configure extension.
    const CLIENT_LINES: &[&str] = &[
        r#"{"id":1,"method":"mining.configure","params":[["version-rolling","minimum-difficulty","subscribe-extranonce","info"],{"version-rolling.mask":"1fffe000","version-rolling.min-bit-count":16,"minimum-difficulty.value":2048,"info.connection-url":"stratum+tcp://pool.example:3333","info.hw-version":"Antminer S21 Pro","info.sw-version":"Antminer S21 Pro/Wed Jul 31 2024 (v1.0)","info.hw-id":"0123456789abcdef"}]}"#,
        r#"{"id":2,"method":"mining.subscribe","params":["bmminer/2.0.0/Antminer S21 Pro/234000","f4a1c3e2"]}"#,
        r#"{"id":3,"method":"mining.authorize","params":["account.worker-01:with,odd{chars}[]","x"]}"#,
        r#"{"id":4,"method":"mining.extranonce.subscribe","params":[]}"#,
        r#"{"id":5,"method":"mining.suggest_difficulty","params":[8192]}"#,
        r#"{"id":6,"method":"mining.submit","params":["account.worker-01","1a2b","0000000000000000","66b2a1c4","a3f1d27e","1fffe000"]}"#,
        r#"{"id":7,"result":true,"error":null}"#,
    ];

    // A line of small nested values: about 100 times its size once decoded.
    fn dense_line(len: usize) -> String {
        let mut line =
            String::from(r#"{"id":1,"method":"mining.configure","params":[["version-rolling"]"#);
        while line.len() + 10 < len {
            line.push_str(r#",{"":0}"#);
        }
        line.push_str("]}");
        line
    }

    #[test]
    fn client_lines_are_within_the_untrusted_peer_limits() {
        let limits = Sv1ReadLimits::untrusted_peer();
        for line in CLIENT_LINES {
            assert!(line.len() < limits.max_line_length, "{line}");
            assert!(
                !exceeds_structural_tokens(line, limits.max_structural_tokens.unwrap()),
                "{line}"
            );
            serde_json::from_str::<json_rpc::Message>(line).expect("client line decodes");
        }
    }

    #[test]
    fn structural_characters_inside_strings_are_not_counted() {
        let line = format!(
            r#"{{"id":1,"method":"mining.authorize","params":["{}","x"]}}"#,
            "[{,:".repeat(200)
        );
        assert!(!exceeds_structural_tokens(&line, 64));
        // An escaped quote does not end the string.
        let escaped = format!(
            r#"{{"id":1,"method":"m","params":["\"{}"]}}"#,
            ",".repeat(200)
        );
        assert!(!exceeds_structural_tokens(&escaped, 64));
    }

    #[test]
    fn the_budget_is_inclusive() {
        let line = format!("[{}]", "0,".repeat(63) + "0");
        assert!(!exceeds_structural_tokens(&line, 64));
        let line = format!("[{}]", "0,".repeat(64) + "0");
        assert!(exceeds_structural_tokens(&line, 64));
    }

    async fn pair(limits: Sv1ReadLimits) -> (ConnectionSV1, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (
            ConnectionSV1::new_with_limits(server, CancellationToken::new(), limits).await,
            client,
        )
    }

    // The connection must close before the line is decoded, and nothing reaches the receiver.
    async fn assert_closed_without_decoding(line: String) {
        let (connection, mut client) = pair(Sv1ReadLimits::untrusted_peer()).await;
        client
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        // A legitimate line behind it is never delivered either.
        let _ = client
            .write_all(format!("{}\n", CLIENT_LINES[1]).as_bytes())
            .await;
        let received =
            tokio::time::timeout(std::time::Duration::from_secs(5), connection.receive())
                .await
                .expect("the connection is closed");
        assert!(received.is_none(), "nothing is delivered");
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(std::time::Duration::from_secs(5), client.read(&mut buf))
            .await
            .expect("the connection is closed");
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    }

    #[tokio::test]
    async fn a_dense_line_closes_the_connection() {
        assert_closed_without_decoding(dense_line(4000)).await;
    }

    #[tokio::test]
    async fn an_oversized_line_closes_the_connection() {
        let line = format!(
            r#"{{"id":1,"method":"mining.authorize","params":["{}","x"]}}"#,
            "a".repeat(5000)
        );
        assert_closed_without_decoding(line).await;
    }

    #[tokio::test]
    async fn client_lines_are_delivered_under_the_untrusted_peer_limits() {
        let (connection, mut client) = pair(Sv1ReadLimits::untrusted_peer()).await;
        for line in CLIENT_LINES {
            client
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
        }
        for _ in CLIENT_LINES {
            assert!(connection.receive().await.is_some());
        }
    }

    #[tokio::test]
    async fn the_default_limits_still_accept_a_dense_line() {
        let (connection, mut client) = pair(Sv1ReadLimits::default()).await;
        client
            .write_all(format!("{}\n", dense_line(4000)).as_bytes())
            .await
            .unwrap();
        assert!(connection.receive().await.is_some());
    }
}
