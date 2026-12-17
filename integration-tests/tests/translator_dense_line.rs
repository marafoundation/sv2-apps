//! Tests for SV1 lines the translator refuses to decode.
//!
//! The translator's SV1 port is open to any client, and a line is decoded into a JSON tree that
//! can be about a hundred times larger than the line. Lines that are too long, or that hold too
//! many JSON structural characters for a client request, close the connection before they are
//! decoded.

use integration_tests_sv2::{
    interceptor::MessageDirection, sv1_sniffer::SV1MessageFilter,
    template_provider::DifficultyLevel, *,
};
use std::{net::SocketAddr, time::Duration};
use stratum_apps::stratum_core::sv1_api;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const ATTACKERS: usize = 20;
const LINES_PER_ATTACKER: usize = 200;
// RSS the whole test process may gain while the translator is flooded. A decoded dense line of
// this size takes about 400 KB, so the flood would need about 1.6 GB if it were decoded.
const MAX_RSS_GROWTH_KB: u64 = 64 * 1024;

// A mining.configure that is still a valid request, with small nested values packed into its
// params: about 100 times its length once decoded.
fn dense_configure(len: usize) -> String {
    let mut line =
        String::from(r#"{"id":1,"method":"mining.configure","params":[["version-rolling"]"#);
    while line.len() + 10 < len {
        line.push_str(r#",{"":0}"#);
    }
    line.push_str("]}\n");
    line
}

fn rss_kb() -> u64 {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps runs");
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .expect("rss in KiB")
}

// Sends dense lines until the translator closes the connection, and returns how many it wrote.
async fn flood_until_closed(tproxy_addr: SocketAddr, line: String) -> usize {
    let mut stream = TcpStream::connect(tproxy_addr).await.unwrap();
    let mut written = 0;
    for _ in 0..LINES_PER_ATTACKER {
        if stream.write_all(line.as_bytes()).await.is_err() {
            break;
        }
        written += 1;
    }
    let mut buf = [0u8; 1024];
    let closed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "the translator must close a connection that sends dense lines"
    );
    written
}

// Waits until the translator accepts one of the miner's next shares. A share can be refused for
// reasons unrelated to the test, e.g. a job that a new block made stale, so a few are allowed.
async fn assert_a_share_is_accepted(sniffer: &sv1_sniffer::SnifferSV1) {
    tokio::time::timeout(Duration::from_secs(120), async {
        sniffer.clean_queue(MessageDirection::ToUpstream).await;
        sniffer.clean_queue(MessageDirection::ToDownstream).await;
        for _ in 0..10 {
            let mut submit_id = None;
            sniffer
                .wait_and_assert(
                    SV1MessageFilter::WithMessageName("mining.submit"),
                    MessageDirection::ToUpstream,
                    |message| {
                        if let sv1_api::Message::StandardRequest(request) = message {
                            submit_id = Some(request.id);
                        }
                    },
                )
                .await;
            let submit_id = submit_id.expect("mining.submit is a request");
            let mut accepted = false;
            sniffer
                .wait_and_assert(
                    SV1MessageFilter::WithMessageId(submit_id),
                    MessageDirection::ToDownstream,
                    |message| {
                        accepted = matches!(
                            message,
                            sv1_api::Message::OkResponse(response)
                                if response.result == serde_json::Value::Bool(true)
                        );
                    },
                )
                .await;
            if accepted {
                return;
            }
        }
        panic!("none of the miner's last 10 shares was accepted");
    })
    .await
    .expect("the miner's shares are answered");
}

// Clients flooding the SV1 port with dense lines are disconnected before the lines are decoded:
// the translator's memory stays flat, and a miner that is already connected keeps having its
// shares accepted.
#[tokio::test]
async fn dense_lines_close_the_connection_without_disturbing_other_miners() {
    start_tracing();
    let (_tp, tp_addr) = start_template_provider(None, DifficultyLevel::Low);
    let (pool, pool_addr, _) = start_pool(sv2_tp_config(tp_addr), vec![], vec![], false).await;
    let (translator, tproxy_addr, _) =
        start_sv2_translator(&[pool_addr], true, vec![], vec![], None, false).await;
    let (sniffer, sniffer_addr) = start_sv1_sniffer(tproxy_addr);
    let (_minerd_process, _minerd_addr) = start_minerd(sniffer_addr, None, None, false).await;
    assert_a_share_is_accepted(&sniffer).await;

    let rss_before = rss_kb();
    // Lines just under the length limit, and lines over it.
    let attackers: Vec<_> = (0..ATTACKERS)
        .map(|i| {
            let line = dense_configure(if i % 2 == 0 { 4000 } else { 60_000 });
            tokio::spawn(flood_until_closed(tproxy_addr, line))
        })
        .collect();
    let mut lines_written = 0;
    for attacker in attackers {
        lines_written += attacker.await.expect("attacker task");
    }
    let rss_after = rss_kb();
    tracing::info!(
        lines_written,
        rss_before_kib = rss_before,
        rss_after_kib = rss_after,
        "dense-line flood done"
    );

    assert!(
        rss_after.saturating_sub(rss_before) < MAX_RSS_GROWTH_KB,
        "RSS grew from {rss_before} KiB to {rss_after} KiB"
    );
    assert_a_share_is_accepted(&sniffer).await;
    shutdown_all!(translator, pool);
}
