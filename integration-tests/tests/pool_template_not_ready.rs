//! Tests for the pool while its cached future template and its cached prev-hash disagree.
//!
//! The Template Provider sends a future `NewTemplate` and then the `SetNewPrevHash` that
//! activates it. Between the two the pool holds the new template, but the prev-hash of the old
//! one, and a channel opened then can't be set up. The pool refuses that one request with
//! `template-not-ready` and keeps running.
//!
//! The tests hold that window open by dropping the `SetNewPrevHash` that follows a mined block,
//! with a sniffer between the Template Provider and the pool.

use integration_tests_sv2::{
    interceptor::{IgnoreGate, IgnoreMessage, MessageDirection},
    mock_roles::{MockDownstream, WithSetup},
    sniffer::Sniffer,
    template_provider::{DifficultyLevel, TemplateProvider},
    utils::{create_upstream, get_available_address},
    *,
};
use pool_sv2::PoolSv2;
use std::{net::SocketAddr, time::Duration};
use stratum_apps::stratum_core::{
    common_messages_sv2::*,
    mining_sv2::*,
    parsers_sv2::{AnyMessageOwned, MiningOwned},
    template_distribution_sv2::{MESSAGE_TYPE_SET_NEW_PREV_HASH, MESSAGE_TYPE_SUBMIT_SOLUTION},
};
use tokio::net::TcpStream;

const ERROR_CODE_TEMPLATE_NOT_READY: &str = "template-not-ready";
// Bounds how long a wait lasts when the pool has stopped answering.
const SNIFFER_TIMEOUT_SECS: u64 = 30;
const REQUIRES_STANDARD_JOBS: u32 = 1;

// A Template Provider, a Pool, and a connected Sv2 client with a standard channel, whose jobs
// show when the Pool has handled a `NewTemplate`.
//
// A sniffer between the Template Provider and the Pool drops the `SetNewPrevHash` that follows a
// block mined while the gate is armed. It also drops `SubmitSolution`, so that miners connected
// to the Pool can't find blocks, which would end the window.
struct Scenario {
    tp: TemplateProvider,
    gate: IgnoreGate,
    pool: PoolSv2,
    pool_addr: SocketAddr,
    witness: Sniffer<'static>,
    _witness_tx: async_channel::Sender<AnyMessageOwned>,
}

impl Scenario {
    async fn start() -> Self {
        start_tracing();
        let (tp, tp_addr) = start_template_provider(None, DifficultyLevel::Low);
        let (drop_set_new_prev_hash, gate) = IgnoreMessage::gated(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SET_NEW_PREV_HASH,
        );
        let (tp_sniffer, tp_sniffer_addr) = start_sniffer(
            "tp-pool",
            tp_addr,
            false,
            vec![
                drop_set_new_prev_hash.into(),
                IgnoreMessage::new(MessageDirection::ToUpstream, MESSAGE_TYPE_SUBMIT_SOLUTION)
                    .into(),
            ],
            Some(SNIFFER_TIMEOUT_SECS),
        );
        let (pool, pool_addr, _) =
            start_pool(sv2_tp_config(tp_sniffer_addr), vec![], vec![], false).await;

        // The first `SetNewPrevHash` is the Pool's initial one. Once the Pool has it, the gate
        // can be armed for the one after a block.
        tp_sniffer
            .wait_for_message_type_and_clean_queue(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_SET_NEW_PREV_HASH,
            )
            .await;

        let (witness, witness_addr) = start_sniffer(
            "witness",
            pool_addr,
            false,
            vec![],
            Some(SNIFFER_TIMEOUT_SECS),
        );
        let witness_tx = MockDownstream::new(
            witness_addr,
            WithSetup::yes_with_defaults(Protocol::MiningProtocol, REQUIRES_STANDARD_JOBS),
        )
        .start()
        .await;
        witness
            .wait_for_message_type_and_clean_queue(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
            )
            .await;
        witness_tx
            .send(open_standard_channel(0))
            .await
            .expect("witness connection is open");
        witness
            .wait_for_message_type(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH,
            )
            .await;
        witness.clean_queue(MessageDirection::ToDownstream);

        // `tp_sniffer` has done its part; the tasks it started keep forwarding.
        drop(tp_sniffer);
        Self {
            tp,
            gate,
            pool,
            pool_addr,
            witness,
            _witness_tx: witness_tx,
        }
    }

    // Mines a block whose `SetNewPrevHash` the Pool never receives, and waits until the Pool has
    // handled the block's `NewTemplate`.
    async fn open_window(&self) {
        self.witness.clean_queue(MessageDirection::ToDownstream);
        self.gate.arm(1);
        self.tp.generate_blocks(1);
        self.gate
            .wait_until_consumed(Duration::from_secs(SNIFFER_TIMEOUT_SECS))
            .await;
        // The Pool sends the witness the future job after caching the template.
        wait_for_future_job(&self.witness).await;
    }

    // Mines a block whose `SetNewPrevHash` reaches the Pool, and waits until the Pool has
    // handled it.
    async fn close_window(&self) {
        assert_eq!(self.gate.remaining(), 0, "the window is already closed");
        self.witness.clean_queue(MessageDirection::ToDownstream);
        self.tp.generate_blocks(1);
        self.witness
            .wait_for_message_type_and_clean_queue(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH,
            )
            .await;
    }

    // The Pool's listener only exists while the Pool is running. A shutdown that has only just
    // been requested can still pass this; the later steps of each test then fail on it.
    async fn assert_pool_accepts_connections(&self) {
        TcpStream::connect(self.pool_addr)
            .await
            .expect("the pool must still accept connections");
    }
}

// Waits for a future `NewMiningJob`, which is the one that follows a future `NewTemplate`.
async fn wait_for_future_job(sniffer: &Sniffer<'_>) {
    loop {
        sniffer
            .wait_for_message_type(MessageDirection::ToDownstream, MESSAGE_TYPE_NEW_MINING_JOB)
            .await;
        while let Some((_, message)) = sniffer.next_message_from_upstream() {
            if let AnyMessageOwned::Mining(MiningOwned::NewMiningJob(job)) = message {
                if job.ntime_start.into_inner().is_none() {
                    return;
                }
            }
        }
    }
}

fn open_standard_channel(request_id: u32) -> AnyMessageOwned {
    AnyMessageOwned::Mining(MiningOwned::OpenStandardMiningChannel(
        OpenStandardMiningChannelOwned {
            request_id,
            user_identity: "miner".to_string().try_into().unwrap(),
            nominal_hash_rate: 1000.0,
            max_target: vec![0xff; 32].try_into().unwrap(),
        },
    ))
}

fn open_extended_channel(request_id: u32) -> AnyMessageOwned {
    AnyMessageOwned::Mining(MiningOwned::OpenExtendedMiningChannel(
        OpenExtendedMiningChannelOwned {
            request_id,
            user_identity: "miner".to_string().try_into().unwrap(),
            nominal_hash_rate: 1000.0,
            max_target: vec![0xff; 32].try_into().unwrap(),
            min_extranonce_size: 8,
        },
    ))
}

// An Sv2 client that is connected to the Pool, and that can be sent to open channels.
struct Client {
    sniffer: Sniffer<'static>,
    tx: async_channel::Sender<AnyMessageOwned>,
}

impl Client {
    async fn connect(identifier: &'static str, pool_addr: SocketAddr) -> Self {
        let (sniffer, sniffer_addr) = start_sniffer(
            identifier,
            pool_addr,
            false,
            vec![],
            Some(SNIFFER_TIMEOUT_SECS),
        );
        let tx = MockDownstream::new(
            sniffer_addr,
            WithSetup::yes_with_defaults(Protocol::MiningProtocol, 0),
        )
        .start()
        .await;
        sniffer
            .wait_for_message_type_and_clean_queue(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
            )
            .await;
        Self { sniffer, tx }
    }

    async fn send(&self, message: AnyMessageOwned) {
        self.tx
            .send(message)
            .await
            .expect("client connection is open");
    }

    // The refusal must be the only thing the Pool sent back.
    async fn assert_refused(&self, request_id: u32) {
        self.sniffer
            .wait_for_message_type(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_OPEN_MINING_CHANNEL_ERROR,
            )
            .await;
        match self.sniffer.next_message_from_upstream() {
            Some((_, AnyMessageOwned::Mining(MiningOwned::OpenMiningChannelError(error)))) => {
                assert_eq!(error.request_id, request_id);
                assert_eq!(
                    error.error_code.as_utf8_or_hex(),
                    ERROR_CODE_TEMPLATE_NOT_READY
                );
            }
            other => panic!("expected OpenMiningChannel.Error, got {other:?}"),
        }
        assert!(
            self.sniffer.next_message_from_upstream().is_none(),
            "the refusal must be the only message sent back"
        );
    }

    // A successful open is the success, the channel's future job, and the SetNewPrevHash that
    // activates it.
    async fn assert_standard_opened(&self, request_id: u32) {
        self.sniffer
            .wait_for_message_type(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH,
            )
            .await;
        assert_mining_message!(
            self.sniffer.next_message_from_upstream(),
            OpenStandardMiningChannelSuccess,
            request_id,
            request_id
        );
        assert_mining_message!(self.sniffer.next_message_from_upstream(), NewMiningJob);
        assert_mining_message!(self.sniffer.next_message_from_upstream(), SetNewPrevHash);
    }

    async fn assert_extended_opened(&self, request_id: u32) {
        self.sniffer
            .wait_for_message_type(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH,
            )
            .await;
        assert_mining_message!(
            self.sniffer.next_message_from_upstream(),
            OpenExtendedMiningChannelSuccess,
            request_id,
            request_id
        );
        assert_mining_message!(
            self.sniffer.next_message_from_upstream(),
            NewExtendedMiningJob
        );
        assert_mining_message!(self.sniffer.next_message_from_upstream(), SetNewPrevHash);
    }
}

// A standard channel opened between a future template and its prev-hash is refused, and the Pool
// goes on answering the same connection.
#[tokio::test]
async fn standard_channel_opened_in_the_window_is_refused() {
    let scenario = Scenario::start().await;
    let client = Client::connect("standard-client", scenario.pool_addr).await;

    scenario.open_window().await;

    client.send(open_standard_channel(1)).await;
    client.assert_refused(1).await;

    // The connection was kept, and the Pool is still handling its messages.
    client.send(open_standard_channel(2)).await;
    client.assert_refused(2).await;
    scenario.assert_pool_accepts_connections().await;
    scenario.pool.shutdown().await;
}

// The same holds for an extended channel.
#[tokio::test]
async fn extended_channel_opened_in_the_window_is_refused() {
    let scenario = Scenario::start().await;
    let client = Client::connect("extended-client", scenario.pool_addr).await;

    scenario.open_window().await;

    client.send(open_extended_channel(1)).await;
    client.assert_refused(1).await;

    client.send(open_extended_channel(2)).await;
    client.assert_refused(2).await;
    scenario.assert_pool_accepts_connections().await;
    scenario.pool.shutdown().await;
}

// A refusal doesn't affect the channels that are already open.
#[tokio::test]
async fn open_channel_keeps_working_while_the_window_is_open() {
    let scenario = Scenario::start().await;
    let (device_sniffer, device_sniffer_addr) = start_sniffer(
        "device",
        scenario.pool_addr,
        false,
        vec![],
        Some(SNIFFER_TIMEOUT_SECS),
    );
    start_mining_device_sv2(device_sniffer_addr, None, None, None, 1, None, false);
    device_sniffer
        .wait_for_message_type_and_clean_queue(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SUBMIT_SHARES_SUCCESS,
        )
        .await;
    let client = Client::connect("client", scenario.pool_addr).await;

    scenario.open_window().await;

    // A refused open on another connection does not disturb the device, which goes on
    // submitting shares that the Pool accepts.
    client.send(open_standard_channel(1)).await;
    client.assert_refused(1).await;
    device_sniffer.clean_queue(MessageDirection::ToDownstream);
    device_sniffer
        .wait_for_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SUBMIT_SHARES_SUCCESS,
        )
        .await;
    scenario.assert_pool_accepts_connections().await;
    scenario.pool.shutdown().await;
}

// Once the prev-hash of the latest template arrives, the same connection can open standard and
// extended channels.
#[tokio::test]
async fn channels_open_once_the_window_has_closed() {
    let scenario = Scenario::start().await;
    let client = Client::connect("recovering-client", scenario.pool_addr).await;

    scenario.open_window().await;
    client.send(open_standard_channel(1)).await;
    client.assert_refused(1).await;
    client.send(open_extended_channel(2)).await;
    client.assert_refused(2).await;

    scenario.close_window().await;

    client.send(open_standard_channel(3)).await;
    client.assert_standard_opened(3).await;
    client.send(open_extended_channel(4)).await;
    client.assert_extended_opened(4).await;

    // A new connection gets served too.
    let new_client = Client::connect("new-client", scenario.pool_addr).await;
    new_client.send(open_extended_channel(5)).await;
    new_client.assert_extended_opened(5).await;
    scenario.pool.shutdown().await;
}

// An aggregated translator whose extended channel is refused with template-not-ready sends it
// again to the same upstream after each retry delay. While the window stays open every attempt is
// refused, and the translator then falls back to its next upstream. That upstream is a second
// route to the same Pool, which only comes up after the window has closed, so the translator gets
// its channel.
#[tokio::test]
async fn aggregated_translator_retries_a_refused_open_then_falls_back() {
    let scenario = Scenario::start().await;
    let (refused_sniffer, refused_sniffer_addr) = start_sniffer(
        "translator-pool-refused",
        scenario.pool_addr,
        false,
        vec![],
        Some(SNIFFER_TIMEOUT_SECS),
    );
    let fallback_sniffer_addr = get_available_address();
    let (translator, tproxy_addr, _) = start_sv2_translator(
        &[refused_sniffer_addr, fallback_sniffer_addr],
        true,
        vec![],
        vec![],
        None,
        false,
    )
    .await;
    refused_sniffer
        .wait_for_message_type_and_clean_queue(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
        )
        .await;

    scenario.open_window().await;

    // The translator opens its upstream channel when the first miner connects.
    let (_minerd_process, _minerd_addr) = start_minerd(tproxy_addr, None, None, false).await;
    // The first open and its 4 retries, all on this upstream.
    let mut refusals = 0;
    while refusals < 5 {
        refused_sniffer
            .wait_for_message_type(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_OPEN_MINING_CHANNEL_ERROR,
            )
            .await;
        while let Some((_, message)) = refused_sniffer.next_message_from_upstream() {
            if let AnyMessageOwned::Mining(MiningOwned::OpenMiningChannelError(error)) = message {
                assert_eq!(
                    error.error_code.as_utf8_or_hex(),
                    ERROR_CODE_TEMPLATE_NOT_READY
                );
                refusals += 1;
            }
        }
    }

    scenario.close_window().await;

    // The translator retries its upstreams for a few seconds, which is longer than closing the
    // window takes.
    let fallback_sniffer = Sniffer::new(
        "translator-pool-fallback",
        fallback_sniffer_addr,
        scenario.pool_addr,
        false,
        vec![],
        Some(SNIFFER_TIMEOUT_SECS),
    );
    fallback_sniffer.start();
    fallback_sniffer
        .wait_for_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL_SUCCESS,
        )
        .await;
    scenario.assert_pool_accepts_connections().await;
    shutdown_all!(translator, scenario.pool);
}

// A connection made while the window is open is not set up, because the Pool can't build its
// group channel. That must cost only that connection, not the pool.
#[tokio::test]
async fn connection_made_in_the_window_does_not_stop_the_pool() {
    let scenario = Scenario::start().await;
    scenario.open_window().await;

    // The Pool completes the noise handshake and then builds the group channel, so the
    // connection is closed right after the handshake.
    let stream = TcpStream::connect(scenario.pool_addr)
        .await
        .expect("the pool must accept the connection");
    let (from_pool, _to_pool) = create_upstream(stream)
        .await
        .expect("noise handshake with the pool");
    let closed = tokio::time::timeout(Duration::from_secs(SNIFFER_TIMEOUT_SECS), from_pool.recv())
        .await
        .expect("the pool must close the connection made in the window");
    assert!(
        closed.is_err(),
        "the connection must be closed, got {closed:?}"
    );
    // Only that connection: the Pool still runs while the window is open.
    scenario.assert_pool_accepts_connections().await;

    scenario.close_window().await;
    let client = Client::connect("after-the-window", scenario.pool_addr).await;
    client.send(open_extended_channel(1)).await;
    client.assert_extended_opened(1).await;
    scenario.pool.shutdown().await;
}

// Connections made continuously while blocks are found are set up concurrently with template
// distribution, some of them while a future template is being distributed. None of them may
// stop the Pool, which keeps moving its channels to each new tip.
#[tokio::test]
async fn connections_made_while_blocks_are_found_do_not_stop_the_pool() {
    let scenario = Scenario::start().await;
    let pool_addr = scenario.pool_addr;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let connector = {
        let stop = stop.clone();
        tokio::spawn(async move {
            let mut connections = 0usize;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                match TcpStream::connect(pool_addr).await {
                    Ok(stream) => {
                        // Dropped right away: setting it up is what matters here.
                        let _ = create_upstream(stream).await;
                        connections += 1;
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
            connections
        })
    };

    for _ in 0..5 {
        scenario.close_window().await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let connections = connector.await.unwrap();
    assert!(connections > 0, "no connection was made");

    scenario.assert_pool_accepts_connections().await;
    let client = Client::connect("after-the-blocks", scenario.pool_addr).await;
    client.send(open_extended_channel(1)).await;
    client.assert_extended_opened(1).await;
    scenario.pool.shutdown().await;
}
