//! Tests for channel setup while the cached future template and the cached prev-hash carry
//! different template IDs, i.e. between a future `NewTemplate` and its `SetNewPrevHash`.

use async_channel::{Receiver, unbounded};
use stratum_apps::{
    config_helpers::CoinbaseRewardScript,
    key_utils::{Secp256k1PublicKey, Secp256k1SecretKey},
    stratum_core::{
        bitcoin::{ScriptBuf, Target},
        handlers_sv2::{
            HandleMiningMessagesFromClientOwnedAsync,
            HandleTemplateDistributionMessagesFromServerOwnedAsync,
        },
        mining_sv2::{OpenExtendedMiningChannelOwned, OpenStandardMiningChannelOwned},
        parsers_sv2::MiningOwned,
        template_distribution_sv2::{NewTemplateOwned, SetNewPrevHashOwned},
    },
    tp_type::TemplateProviderType,
};

use super::*;
use crate::{
    config::{AuthorityConfig, ConnectionConfig, PoolConfig},
    utils::DownstreamMessage,
};

const DOWNSTREAM_ID: DownstreamId = 1;
const REQUEST_ID: u32 = 42;
const PUBLIC_KEY: &str = "9auqWEzQDVyd2oe1JVGFLMLHZtCo2FFqZwtKA5gd9xbuEu7PH72";
const SECRET_KEY: &str = "mkDLTBBRxdBv998612qipDYoTK3YUrqLe8uWw7gu3iXbSrn2n";

fn future_template(template_id: u64) -> NewTemplateOwned {
    NewTemplateOwned {
        template_id,
        future_template: true,
        version: 536_870_912,
        coinbase_tx_version: 2,
        coinbase_prefix: vec![82, 0].try_into().unwrap(),
        coinbase_tx_input_sequence: u32::MAX,
        coinbase_tx_value_remaining: 5_000_000_000,
        coinbase_tx_outputs_count: 0,
        coinbase_tx_outputs: vec![].try_into().unwrap(),
        coinbase_tx_locktime: 0,
        merkle_path: vec![].try_into().unwrap(),
    }
}

fn prev_hash(template_id: u64) -> SetNewPrevHashOwned {
    SetNewPrevHashOwned {
        template_id,
        prev_hash: [template_id as u8; 32].into(),
        ntime_start: 1_747_092_633,
        n_bits: 0x207f_ffff,
        target: Target::MAX.to_le_bytes().into(),
    }
}

fn test_config() -> PoolConfig {
    PoolConfig::new(
        ConnectionConfig::new(
            "127.0.0.1:0".parse().unwrap(),
            3600,
            "test-pool".to_string(),
        ),
        TemplateProviderType::Sv2Tp {
            address: "127.0.0.1:0".to_string(),
            public_key: None,
        },
        AuthorityConfig::new(
            Secp256k1PublicKey::try_from(PUBLIC_KEY.to_string()).unwrap(),
            Secp256k1SecretKey::try_from(SECRET_KEY.to_string()).unwrap(),
        ),
        CoinbaseRewardScript::from_descriptor("addr(tb1qa0sm0hxzj0x25rh8gw5xlzwlsfvvyz8u96w3p8)")
            .unwrap(),
        6.0,
        1,
        1,
        vec![],
        vec![],
        None,
        None,
        None,
    )
}

/// A channel manager with downstream 1 registered, whose cached future template and prev-hash
/// carry the given template IDs, and the queue of what it sends to that downstream.
async fn channel_manager_with_cached(
    template_id: u64,
    prev_hash_template_id: u64,
) -> (ChannelManager, Receiver<DownstreamMessage>) {
    let (tp_sender, tp_receiver) = unbounded();
    let (_downstream_sender, downstream_receiver) = unbounded();
    let manager = ChannelManager::new(
        test_config(),
        tp_sender,
        tp_receiver,
        downstream_receiver,
        vec![],
        None,
    )
    .await
    .expect("channel manager");
    manager
        .last_future_template
        .set(Some(future_template(template_id)))
        .unwrap();
    manager
        .last_new_prev_hash
        .set(Some(prev_hash(prev_hash_template_id)))
        .unwrap();
    manager
        .downstreams
        .insert(DOWNSTREAM_ID, Downstream::for_test(DOWNSTREAM_ID));
    let (to_downstream, sent_to_downstream) = unbounded();
    manager
        .channel_manager_io
        .downstream_sender
        .insert(DOWNSTREAM_ID, to_downstream);
    (manager, sent_to_downstream)
}

fn open_standard_channel() -> OpenStandardMiningChannelOwned {
    OpenStandardMiningChannelOwned {
        request_id: REQUEST_ID,
        user_identity: "miner".to_string().try_into().unwrap(),
        nominal_hash_rate: 1_000.0,
        max_target: Target::MAX.to_le_bytes().into(),
    }
}

fn open_extended_channel() -> OpenExtendedMiningChannelOwned {
    OpenExtendedMiningChannelOwned {
        request_id: REQUEST_ID,
        user_identity: "miner".to_string().try_into().unwrap(),
        nominal_hash_rate: 1_000.0,
        max_target: Target::MAX.to_le_bytes().into(),
        min_extranonce_size: 8,
    }
}

fn sent(sent_to_downstream: &Receiver<DownstreamMessage>) -> Vec<MiningOwned> {
    std::iter::from_fn(|| {
        sent_to_downstream
            .try_recv()
            .ok()
            .map(|(message, _)| message)
    })
    .collect()
}

/// Asserts that the refusal is the only message the downstream was sent.
fn assert_only_refused(sent_to_downstream: &Receiver<DownstreamMessage>) {
    let messages = sent(sent_to_downstream);
    let [MiningOwned::OpenMiningChannelError(refusal)] = messages.as_slice() else {
        panic!("expected a lone OpenMiningChannel.Error, got {messages:?}");
    };
    assert_eq!(refusal.request_id, REQUEST_ID);
    assert_eq!(refusal.error_code.as_utf8_or_hex(), "template-not-ready");
}

fn registered_channels(manager: &ChannelManager) -> usize {
    manager
        .downstreams
        .with(&DOWNSTREAM_ID, |downstream| {
            downstream.standard_channels.len() + downstream.extended_channels.len()
        })
        .expect("downstream registered")
}

#[tokio::test]
async fn template_not_ready_only_when_both_are_cached_and_differ() {
    let (manager, _) = channel_manager_with_cached(2, 1).await;
    assert!(manager.template_not_ready().unwrap());

    manager.last_new_prev_hash.set(Some(prev_hash(2))).unwrap();
    assert!(!manager.template_not_ready().unwrap());

    manager.last_new_prev_hash.set(None).unwrap();
    assert!(!manager.template_not_ready().unwrap());

    manager.last_new_prev_hash.set(Some(prev_hash(1))).unwrap();
    manager.last_future_template.set(None).unwrap();
    assert!(!manager.template_not_ready().unwrap());
}

#[tokio::test]
async fn standard_open_between_template_and_prev_hash_is_refused() {
    let (mut manager, sent_to_downstream) = channel_manager_with_cached(2, 1).await;

    manager
        .handle_open_standard_mining_channel(Some(DOWNSTREAM_ID), open_standard_channel(), None)
        .await
        .expect("a refusal is not an error that tears anything down");

    assert_only_refused(&sent_to_downstream);
    assert_eq!(registered_channels(&manager), 0);
}

#[tokio::test]
async fn extended_open_between_template_and_prev_hash_is_refused() {
    let (mut manager, sent_to_downstream) = channel_manager_with_cached(2, 1).await;

    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), open_extended_channel(), None)
        .await
        .expect("a refusal is not an error that tears anything down");

    assert_only_refused(&sent_to_downstream);
    assert_eq!(registered_channels(&manager), 0);
}

#[tokio::test]
async fn refused_opens_keep_the_downstream_registered() {
    let (mut manager, _sent_to_downstream) = channel_manager_with_cached(2, 1).await;

    manager
        .handle_open_standard_mining_channel(Some(DOWNSTREAM_ID), open_standard_channel(), None)
        .await
        .unwrap();
    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), open_extended_channel(), None)
        .await
        .unwrap();

    assert!(manager.downstreams.with(&DOWNSTREAM_ID, |_| ()).is_some());
}

#[tokio::test]
async fn opens_succeed_when_template_and_prev_hash_match() {
    let (mut manager, sent_to_downstream) = channel_manager_with_cached(2, 2).await;

    manager
        .handle_open_standard_mining_channel(Some(DOWNSTREAM_ID), open_standard_channel(), None)
        .await
        .unwrap();
    let messages = sent(&sent_to_downstream);
    assert!(
        matches!(
            messages.first(),
            Some(MiningOwned::OpenStandardMiningChannelSuccess(_))
        ),
        "{messages:?}"
    );

    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), open_extended_channel(), None)
        .await
        .unwrap();
    let messages = sent(&sent_to_downstream);
    assert!(
        matches!(
            messages.first(),
            Some(MiningOwned::OpenExtendedMiningChannelSuccess(_))
        ),
        "{messages:?}"
    );

    assert_eq!(registered_channels(&manager), 2);
}

#[tokio::test]
async fn opens_succeed_once_the_prev_hash_catches_up() {
    let (mut manager, sent_to_downstream) = channel_manager_with_cached(2, 1).await;

    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), open_extended_channel(), None)
        .await
        .unwrap();
    assert_only_refused(&sent_to_downstream);

    manager.last_new_prev_hash.set(Some(prev_hash(2))).unwrap();
    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), open_extended_channel(), None)
        .await
        .unwrap();
    let messages = sent(&sent_to_downstream);
    assert!(
        matches!(
            messages.first(),
            Some(MiningOwned::OpenExtendedMiningChannelSuccess(_))
        ),
        "{messages:?}"
    );
}

#[tokio::test]
async fn extended_open_for_custom_work_is_not_refused_on_a_mismatch() {
    let (mut manager, sent_to_downstream) = channel_manager_with_cached(2, 1).await;
    manager
        .downstreams
        .with(&DOWNSTREAM_ID, |downstream| {
            downstream
                .requires_custom_work
                .store(true, Ordering::SeqCst)
        })
        .unwrap();

    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), open_extended_channel(), None)
        .await
        .expect("a custom-work channel holds no future job, so it activates on any prev-hash");

    let messages = sent(&sent_to_downstream);
    assert!(
        matches!(
            messages.first(),
            Some(MiningOwned::OpenExtendedMiningChannelSuccess(_))
        ),
        "{messages:?}"
    );
    assert_eq!(registered_channels(&manager), 1);
}

#[tokio::test]
async fn connecting_between_template_and_prev_hash_skips_only_that_downstream() {
    let (manager, _) = channel_manager_with_cached(2, 1).await;

    // A disconnect makes the accept loop drop just the connecting downstream; a shutdown would
    // stop the whole pool.
    let error = manager.bootstrap_group_channel(1, 7).unwrap_err();
    assert!(matches!(error.action, Action::Disconnect(7)), "{error:?}");

    manager.last_new_prev_hash.set(Some(prev_hash(2))).unwrap();
    assert!(manager.bootstrap_group_channel(1, 7).is_ok());
}

// A downstream set up from the previous template while the latest future template was being
// distributed never gets that template. Its group channel then has no future job, and the
// prev-hash that activates the template moves it to the new tip like the others; the pool keeps
// running and the downstream can open channels on the new tip.
#[tokio::test]
async fn prev_hash_moves_a_downstream_that_missed_its_template_to_the_new_tip() {
    const LATE_ID: DownstreamId = 2;
    let (mut manager, _) = channel_manager_with_cached(1, 1).await;
    set_group_channel(
        &manager,
        DOWNSTREAM_ID,
        manager.bootstrap_group_channel(1, DOWNSTREAM_ID).unwrap(),
    );

    // Set up from template 1, but registered only after template 2 was distributed.
    let late = Downstream::for_test(LATE_ID);
    late.group_channel
        .set(manager.bootstrap_group_channel(1, LATE_ID).unwrap())
        .unwrap();
    distribute_future_template(&manager, 2);
    let sent_to_late = register(&manager, LATE_ID, late);

    manager
        .handle_set_new_prev_hash(None, prev_hash(2), None)
        .await
        .expect("a downstream that missed the template must not stop the pool");

    for downstream_id in [DOWNSTREAM_ID, LATE_ID] {
        assert_eq!(
            group_chain_tip(&manager, downstream_id),
            Some(prev_hash(2).prev_hash.as_ref().to_vec()),
            "downstream {downstream_id}"
        );
    }
    manager
        .handle_open_extended_mining_channel(Some(LATE_ID), open_extended_channel(), None)
        .await
        .unwrap();
    let messages = sent(&sent_to_late);
    assert!(
        matches!(
            messages.as_slice(),
            [
                MiningOwned::OpenExtendedMiningChannelSuccess(_),
                MiningOwned::NewExtendedMiningJob(_),
                MiningOwned::SetNewPrevHash(_),
            ]
        ),
        "{messages:?}"
    );
}

// A downstream whose channels hold a future job, but not one for the template a prev-hash
// activates, is disconnected; the other downstreams move to the new tip and the pool keeps
// running.
#[tokio::test]
async fn prev_hash_disconnects_only_a_downstream_without_a_job_for_its_template() {
    const MISMATCHED_ID: DownstreamId = 2;
    let (mut manager, _) = channel_manager_with_cached(1, 1).await;
    set_group_channel(
        &manager,
        DOWNSTREAM_ID,
        manager.bootstrap_group_channel(1, DOWNSTREAM_ID).unwrap(),
    );
    let mismatched = Downstream::for_test(MISMATCHED_ID);
    mismatched
        .group_channel
        .set(manager.bootstrap_group_channel(1, MISMATCHED_ID).unwrap())
        .unwrap();
    mismatched
        .group_channel
        .with(|group| group.on_new_template(future_template(3), coinbase_outputs()))
        .unwrap()
        .unwrap();
    distribute_future_template(&manager, 2);
    let _sent_to_mismatched = register(&manager, MISMATCHED_ID, mismatched);

    manager
        .handle_set_new_prev_hash(None, prev_hash(2), None)
        .await
        .expect("a downstream without a job for the template must not stop the pool");

    assert!(!manager.downstreams.contains_key(&MISMATCHED_ID));
    assert!(
        !manager
            .channel_manager_io
            .downstream_sender
            .contains_key(&MISMATCHED_ID)
    );
    assert_eq!(
        group_chain_tip(&manager, DOWNSTREAM_ID),
        Some(prev_hash(2).prev_hash.as_ref().to_vec())
    );
}

// A downstream registered after a future template was distributed is caught when it registers,
// before the template's prev-hash arrives.
#[tokio::test]
async fn a_downstream_set_up_before_the_latest_future_template_is_detected() {
    const LATE_ID: DownstreamId = 2;
    let (manager, _) = channel_manager_with_cached(1, 1).await;
    let late = Downstream::for_test(LATE_ID);
    late.group_channel
        .set(manager.bootstrap_group_channel(1, LATE_ID).unwrap())
        .unwrap();
    assert!(!manager.missed_future_template(&late, Some(1)));

    manager
        .last_future_template
        .set(Some(future_template(2)))
        .unwrap();
    assert!(manager.missed_future_template(&late, Some(1)));
}

// Templates the handler distributes after the downstream registered reach it, so they never
// make it look like it missed one.
#[tokio::test]
async fn templates_distributed_after_registration_are_not_missed() {
    const ID: DownstreamId = 2;
    let (manager, _) = channel_manager_with_cached(1, 1).await;
    let downstream = Downstream::for_test(ID);
    downstream
        .group_channel
        .set(manager.bootstrap_group_channel(1, ID).unwrap())
        .unwrap();
    let _sent = register(&manager, ID, downstream.clone());

    // A future template distributed to it: the cache moved on, but the downstream has the job.
    distribute_future_template(&manager, 2);
    assert!(!manager.missed_future_template(&downstream, Some(1)));

    // The template and its prev-hash both handled: the template's job is now the active one.
    manager.last_new_prev_hash.set(Some(prev_hash(2))).unwrap();
    downstream
        .group_channel
        .with(|group| group.on_set_new_prev_hash(prev_hash(2)))
        .unwrap()
        .unwrap();
    assert!(!manager.missed_future_template(&downstream, Some(1)));

    // A non-future template replaces its active job without changing the cached future one.
    let (manager, _) = channel_manager_with_cached(1, 1).await;
    let downstream = Downstream::for_test(ID);
    downstream
        .group_channel
        .set(manager.bootstrap_group_channel(1, ID).unwrap())
        .unwrap();
    let mut current = future_template(5);
    current.future_template = false;
    downstream
        .group_channel
        .with(|group| group.on_new_template(current, coinbase_outputs()))
        .unwrap()
        .unwrap();
    assert!(!manager.missed_future_template(&downstream, Some(1)));
}

// A downstream with channels that missed the template its prev-hash activates is left with no
// active job; the prev-hash disconnects it and moves the others to the new tip.
#[tokio::test]
async fn prev_hash_disconnects_a_downstream_with_channels_that_missed_its_template() {
    const LATE_ID: DownstreamId = 2;
    let (mut manager, _) = channel_manager_with_cached(1, 1).await;
    set_group_channel(
        &manager,
        DOWNSTREAM_ID,
        manager.bootstrap_group_channel(1, DOWNSTREAM_ID).unwrap(),
    );
    let late = Downstream::for_test(LATE_ID);
    let mut group = manager.bootstrap_group_channel(1, LATE_ID).unwrap();
    group
        .add_channel_id(7, crate::channel_manager::FULL_EXTRANONCE_SIZE as usize)
        .unwrap();
    late.group_channel.set(group).unwrap();
    distribute_future_template(&manager, 2);
    let _sent_to_late = register(&manager, LATE_ID, late);

    manager
        .handle_set_new_prev_hash(None, prev_hash(2), None)
        .await
        .expect("a downstream that missed the template must not stop the pool");

    assert!(!manager.downstreams.contains_key(&LATE_ID));
    assert_eq!(
        group_chain_tip(&manager, DOWNSTREAM_ID),
        Some(prev_hash(2).prev_hash.as_ref().to_vec())
    );
}

fn set_group_channel(manager: &ChannelManager, downstream_id: DownstreamId, group: GroupChannel) {
    manager
        .downstreams
        .with(&downstream_id, |downstream| {
            downstream.group_channel.set(group).unwrap()
        })
        .unwrap();
}

// Caches future template `template_id` and adds it to the group channels of the registered
// downstreams, as `handle_new_template` does.
fn distribute_future_template(manager: &ChannelManager, template_id: u64) {
    manager
        .last_future_template
        .set(Some(future_template(template_id)))
        .unwrap();
    manager.downstreams.for_each(|_, downstream| {
        downstream
            .group_channel
            .with(|group| group.on_new_template(future_template(template_id), coinbase_outputs()))
            .unwrap()
            .unwrap();
    });
}

fn register(
    manager: &ChannelManager,
    downstream_id: DownstreamId,
    downstream: Downstream,
) -> Receiver<DownstreamMessage> {
    manager.downstreams.insert(downstream_id, downstream);
    let (to_downstream, sent_to_downstream) = unbounded();
    manager
        .channel_manager_io
        .downstream_sender
        .insert(downstream_id, to_downstream);
    sent_to_downstream
}

fn group_chain_tip(manager: &ChannelManager, downstream_id: DownstreamId) -> Option<Vec<u8>> {
    manager
        .downstreams
        .with(&downstream_id, |downstream| {
            downstream
                .group_channel
                .with(|group| {
                    group
                        .get_chain_tip()
                        .map(|tip| tip.prev_hash().as_ref().to_vec())
                })
                .unwrap()
        })
        .expect("downstream registered")
}

fn coinbase_outputs() -> Vec<TxOut> {
    vec![TxOut {
        value: Amount::from_sat(5_000_000_000),
        script_pubkey: ScriptBuf::new(),
    }]
}

// Inside the window a request is still refused for its own error first: the template check comes
// after the user identity and payout checks.
#[tokio::test]
async fn an_invalid_user_identity_is_refused_for_itself_between_template_and_prev_hash() {
    let (mut manager, sent_to_downstream) = channel_manager_with_cached(2, 1).await;
    let invalid = "sri/solo/tb1qbalieiro/worker.1";

    let mut standard = open_standard_channel();
    standard.user_identity = invalid.to_string().try_into().unwrap();
    manager
        .handle_open_standard_mining_channel(Some(DOWNSTREAM_ID), standard, None)
        .await
        .unwrap();
    let mut extended = open_extended_channel();
    extended.user_identity = invalid.to_string().try_into().unwrap();
    manager
        .handle_open_extended_mining_channel(Some(DOWNSTREAM_ID), extended, None)
        .await
        .unwrap();

    let messages = sent(&sent_to_downstream);
    assert_eq!(messages.len(), 2, "{messages:?}");
    for message in messages {
        let MiningOwned::OpenMiningChannelError(refusal) = message else {
            panic!("expected OpenMiningChannel.Error, got {message:?}");
        };
        assert_eq!(refusal.error_code.as_utf8_or_hex(), "invalid-user-identity");
    }
}
