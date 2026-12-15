// This file contains integration tests for the `Sniffer` module.
use integration_tests_sv2::{
    interceptor::{IgnoreMessage, MessageDirection, ReplaceMessage},
    template_provider::DifficultyLevel,
    *,
};
use std::convert::TryInto;
use stratum_apps::stratum_core::{
    common_messages_sv2::{Protocol, SetupConnectionOwned, *},
    parsers_sv2::{AnyMessageOwned, CommonMessagesOwned},
    template_distribution_sv2::*,
};

// This test aims to assert that Sniffer is able to intercept and replace/ignore messages.
// TP -> sniffer_a -> sniffer_b -> Pool
#[tokio::test]
async fn test_sniffer_interception() {
    start_tracing();
    let (_tp, tp_addr) = start_template_provider(None, DifficultyLevel::Low);
    let ignore_message =
        IgnoreMessage::new(MessageDirection::ToDownstream, MESSAGE_TYPE_NEW_TEMPLATE);
    let setup_connection_message =
        AnyMessageOwned::Common(CommonMessagesOwned::SetupConnection(SetupConnectionOwned {
            protocol: Protocol::TemplateDistributionProtocol,
            min_version: 2,
            max_version: 2,
            flags: 0,
            endpoint_host: stratum_apps::stratum_core::binary_sv2::Str0255Owned::try_from(
                "0.0.0.0",
            )
            .unwrap(),
            endpoint_port: 8081,
            vendor: stratum_apps::stratum_core::binary_sv2::Str0255Owned::try_from("Bitmain")
                .unwrap(),
            hardware_version: "901".try_into().unwrap(),
            firmware: "abcX".try_into().unwrap(),
            device_id: "89567".try_into().unwrap(),
        }));
    let setup_connection_replacement = ReplaceMessage::new(
        MessageDirection::ToUpstream,
        MESSAGE_TYPE_SETUP_CONNECTION,
        setup_connection_message,
    );
    let setup_connection_error_message = AnyMessageOwned::Common(
        CommonMessagesOwned::SetupConnectionSuccess(SetupConnectionSuccessOwned {
            flags: 0,
            used_version: 0,
        }),
    );
    let setup_connection_success_replacement = ReplaceMessage::new(
        MessageDirection::ToDownstream,
        MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
        setup_connection_error_message,
    );
    let (sniffer_a, sniffer_a_addr) = start_sniffer(
        "A",
        tp_addr,
        false,
        vec![
            setup_connection_success_replacement.into(),
            ignore_message.into(),
        ],
        None,
    );
    let (sniffer_b, sniffer_b_addr) = start_sniffer(
        "B",
        sniffer_a_addr,
        false,
        vec![setup_connection_replacement.into()],
        None,
    );
    let (pool, _, _) = start_pool(sv2_tp_config(sniffer_b_addr), vec![], vec![], false).await;
    sniffer_a
        .wait_for_message_type(MessageDirection::ToUpstream, MESSAGE_TYPE_SETUP_CONNECTION)
        .await;
    assert_common_message!(
        &sniffer_a.next_message_from_downstream(),
        SetupConnection,
        protocol,
        Protocol::TemplateDistributionProtocol,
        flags,
        0,
        min_version,
        2,
        max_version,
        2,
        endpoint_host,
        stratum_apps::stratum_core::binary_sv2::Str0255Owned::try_from("0.0.0.0").unwrap(),
        endpoint_port,
        8081,
        vendor,
        stratum_apps::stratum_core::binary_sv2::Str0255Owned::try_from("Bitmain").unwrap()
    );
    sniffer_b
        .wait_for_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
        )
        .await;
    assert_common_message!(
        &sniffer_b.next_message_from_upstream(),
        SetupConnectionSuccess,
        used_version,
        0,
        flags,
        0
    );
    assert!(
        !(sniffer_b.has_message_type(MessageDirection::ToDownstream, MESSAGE_TYPE_NEW_TEMPLATE))
    );
    pool.shutdown().await;
}

#[tokio::test]
async fn test_sniffer_wait_for_message_type_with_remove() {
    start_tracing();
    let (_tp, tp_addr) = start_template_provider(None, DifficultyLevel::Low);
    let (sniffer, sniffer_addr) = start_sniffer("", tp_addr, false, vec![], None);
    let (pool, _, _) = start_pool(sv2_tp_config(sniffer_addr), vec![], vec![], false).await;
    assert!(
        sniffer
            .wait_for_message_type_and_clean_queue(
                MessageDirection::ToDownstream,
                MESSAGE_TYPE_SET_NEW_PREV_HASH,
            )
            .await
    );
    assert!(
        !(sniffer.has_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS
        ))
    );
    assert!(
        !(sniffer.has_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SET_NEW_PREV_HASH
        ))
    );
    pool.shutdown().await;
}

// A gated `IgnoreMessage` forwards matching messages until it is armed, then ignores only as many
// as it was armed with.
#[tokio::test]
async fn test_sniffer_gated_ignore_message() {
    start_tracing();
    let (tp, tp_addr) = start_template_provider(None, DifficultyLevel::Low);
    let (ignore_set_new_prev_hash, gate) = IgnoreMessage::gated(
        MessageDirection::ToDownstream,
        MESSAGE_TYPE_SET_NEW_PREV_HASH,
    );
    let (sniffer, sniffer_addr) = start_sniffer(
        "",
        tp_addr,
        false,
        vec![ignore_set_new_prev_hash.into()],
        None,
    );
    let (pool, _, _) = start_pool(sv2_tp_config(sniffer_addr), vec![], vec![], false).await;

    // disarmed, the gate lets the initial SetNewPrevHash through
    sniffer
        .wait_for_message_type_and_clean_queue(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SET_NEW_PREV_HASH,
        )
        .await;
    assert_eq!(gate.remaining(), 0);

    // armed for one message, the gate ignores the SetNewPrevHash of the next block...
    gate.arm(1);
    tp.generate_blocks(1);
    gate.wait_until_consumed(std::time::Duration::from_secs(30))
        .await;
    assert!(!sniffer.has_message_type(
        MessageDirection::ToDownstream,
        MESSAGE_TYPE_SET_NEW_PREV_HASH
    ));

    // ...and forwards the one after that
    tp.generate_blocks(1);
    sniffer
        .wait_for_message_type(
            MessageDirection::ToDownstream,
            MESSAGE_TYPE_SET_NEW_PREV_HASH,
        )
        .await;
    assert_eq!(gate.remaining(), 0);
    pool.shutdown().await;
}
