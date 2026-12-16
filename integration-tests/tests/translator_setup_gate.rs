// Integration test for the aggregated translator's setup-complete gate: SV1 connections that
// never finish subscribe + authorize (port probes, configure-only clients) must not change the
// aggregate, so the pool sees no UpdateChannel for them, and a real miner is unaffected.
use integration_tests_sv2::{interceptor::MessageDirection, template_provider::DifficultyLevel, *};
use std::{net::SocketAddr, time::Duration};
use stratum_apps::stratum_core::{
    common_messages_sv2::{MESSAGE_TYPE_SETUP_CONNECTION, MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS},
    mining_sv2::{MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL_SUCCESS, MESSAGE_TYPE_UPDATE_CHANNEL},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

/// Number of probe connections (bare connects, configure-only and subscribe-only clients). None
/// finishes setup, so none changes the aggregate or sends an UpdateChannel.
const PROBES: usize = 25;

const CONFIGURE: &str = r#"{"id":1,"method":"mining.configure","params":[["version-rolling"],{"version-rolling.mask":"1fffe000","version-rolling.min-bit-count":2}]}"#;
const SUBSCRIBE_ONLY: &str = r#"{"id":2,"method":"mining.subscribe","params":["probe/1.0"]}"#;

/// Opens an SV1 connection, sends `lines` (setup that never completes), reads briefly, and closes.
async fn probe(tproxy: SocketAddr, lines: &[&str]) {
    let Ok(mut stream) = TcpStream::connect(tproxy).await else {
        return;
    };
    for line in lines {
        let _ = stream.write_all(format!("{line}\n").as_bytes()).await;
    }
    let mut buf = [0u8; 1024];
    let _ = tokio::time::timeout(Duration::from_millis(200), stream.read(&mut buf)).await;
}

#[tokio::test]
async fn aggregated_translator_ignores_probe_connections_that_never_finish_setup() {
    start_tracing();

    let (_tp, tp_addr) = start_template_provider(None, DifficultyLevel::Low);
    let (pool, pool_addr, _) = start_pool(sv2_tp_config(tp_addr), vec![], vec![], false).await;
    let (pool_translator_sniffer, pool_translator_sniffer_addr) =
        start_sniffer("0", pool_addr, false, vec![], None);
    let (translator, tproxy_addr, _) = start_sv2_translator(
        &[pool_translator_sniffer_addr],
        true, // aggregated
        vec![],
        vec![],
        None,
        false,
    )
    .await;
    let (sv1_sniffer, sv1_sniffer_addr) = start_sv1_sniffer(tproxy_addr);

    pool_translator_sniffer
        .wait_for_message_type(MessageDirection::ToUpstream, MESSAGE_TYPE_SETUP_CONNECTION)
        .await;
    pool_translator_sniffer
        .wait_for_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
        )
        .await;

    // A real miner opens the aggregated channel and joins the aggregate once its setup is done.
    let (_minerd_process, _) = start_minerd(sv1_sniffer_addr, None, None, false).await;
    pool_translator_sniffer
        .wait_for_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL_SUCCESS,
        )
        .await;
    sv1_sniffer
        .wait_for_message(&["mining.notify"], MessageDirection::ToDownstream)
        .await;
    pool_translator_sniffer
        .wait_for_message_type(MessageDirection::ToUpstream, MESSAGE_TYPE_UPDATE_CHANNEL)
        .await;
    pool_translator_sniffer.clean_queue(MessageDirection::ToUpstream);
    sv1_sniffer
        .clean_queue(MessageDirection::ToDownstream)
        .await;

    // Probes: bare connects, configure-only and subscribe-only clients, concurrently.
    let mut probes = Vec::new();
    for i in 0..PROBES {
        let lines: &'static [&'static str] = match i % 3 {
            0 => &[],
            1 => &[CONFIGURE],
            _ => &[CONFIGURE, SUBSCRIBE_ONLY],
        };
        probes.push(tokio::spawn(probe(tproxy_addr, lines)));
    }
    for p in probes {
        let _ = p.await;
    }

    // None of them finished setup, so the aggregate never changed.
    assert!(
        pool_translator_sniffer
            .assert_message_not_present(
                MessageDirection::ToUpstream,
                MESSAGE_TYPE_UPDATE_CHANNEL,
                Duration::from_secs(3),
            )
            .await,
        "probe connections must not send an aggregate UpdateChannel"
    );
    // The real miner was not asked to reconnect by an open timeout: it is still being fed jobs.
    sv1_sniffer
        .wait_for_message(&["mining.notify"], MessageDirection::ToDownstream)
        .await;

    shutdown_all!(translator, pool);
}
