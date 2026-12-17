//! ## SV1 Server Module
//!
//! This module implements the SV1 server component of the translator,
//! responsible for managing connections with SV1 mining clients.
//!
//! It handles the full lifecycle of SV1 miner interactions, including:
//! - Accepting new SV1 miner connections.
//! - Managing difficulty adjustment for connected miners, including variable difficulty (Vardiff)
//!   logic.
//! - Coordinating with the SV2 channel manager for upstream communication, translating SV1 messages
//!   to SV2 and vice-versa.
//! - Tracking mining jobs, share submissions, and managing keepalive mechanisms.
//!
//! The core component is the [`Sv1Server`] struct, which orchestrates these operations,
//! maintaining state for multiple downstream connections and ensuring seamless translation
//! between SV1 and SV2 protocols.

mod difficulty_manager;
pub mod downstream_message_handler;

use crate::{
    config::TranslatorConfig,
    error::{self, Action, LoopControl, TproxyError, TproxyErrorKind, TproxyResult},
    sv1::{
        downstream::{
            Downstream, ReattachCounters, Sv1Difficulty, Sv1ServerEvent, Sv1SetupRequest,
        },
        job_store::Sv1JobStore,
    },
    utils::{
        AGGREGATED_CHANNEL_ID, KEEPALIVE_JOB_ID_DELIMITER, MAX_FUTURE_BLOCK_TIME,
        SV1_MIN_DIFFICULTY_FOR_INTEGER_POWER_OF_TWO_ROUNDING, ShareOrigin,
        SubmitShareWithChannelId, TproxyMode,
    },
};
use async_channel::{Receiver, Sender, unbounded};
#[cfg(feature = "monitoring")]
use std::net::IpAddr;
use std::{
    collections::{HashSet, VecDeque},
    net::SocketAddr,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
#[cfg(feature = "monitoring")]
use stratum_apps::monitoring::{MinerTelemetry, MinerTelemetryStatus};
use stratum_apps::{
    channel_utils::ReceiverCleanup,
    network_helpers::sv1_connection::{ConnectionSV1, Sv1ReadLimits},
    stratum_core::{
        binary_sv2::Str0255Owned,
        bitcoin::Target,
        channels_sv2::{Vardiff, VardiffState, target::hash_rate_to_target},
        mining_sv2::{CloseChannelOwned, SetNewPrevHashOwned},
        parsers_sv2::MiningOwned,
        stratum_translation::{
            error::StratumTranslationError,
            sv1_to_sv2::{
                build_sv2_open_extended_mining_channel,
                build_sv2_submit_shares_extended_from_sv1_submit,
            },
            sv2_to_sv1::{
                build_sv1_notify_from_sv2,
                build_sv1_set_difficulty_from_sv2_target_with_integer_power_of_two_rounding,
                sv1_advertised_target_from_sv2_target,
            },
        },
        sv1_api::{
            IsServer,
            client_to_server::{SubmitError, SubmitOutcome},
            json_rpc,
            methods::Client2Server,
            server_to_client,
            utils::{Extranonce, HexU32Be},
        },
    },
    sync::{SharedLock, SharedMap},
    task_manager::TaskManager,
    utils::types::{ChannelId, DownstreamId, Hashrate, RequestId, SharesPerMinute},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Builds the `mining.set_difficulty` advertising `target`, paired with the target shares are
/// validated against once it is sent: the advertised difficulty, after SV1 power-of-two rounding.
fn sv1_difficulty(target: Target) -> Result<Sv1Difficulty, StratumTranslationError> {
    let message = build_sv1_set_difficulty_from_sv2_target_with_integer_power_of_two_rounding(
        target,
        SV1_MIN_DIFFICULTY_FOR_INTEGER_POWER_OF_TWO_ROUNDING,
    )?;
    let target = sv1_advertised_target_from_sv2_target(
        target,
        SV1_MIN_DIFFICULTY_FOR_INTEGER_POWER_OF_TWO_ROUNDING,
    )
    .unwrap_or(target);
    Ok(Sv1Difficulty { message, target })
}

#[derive(Clone, Debug)]
struct StoredSv1Job {
    notify: server_to_client::Notify,
    /// Original upstream job time used to cap locally generated keepalive jobs. Keepalives advance
    /// `notify.time`, while this anchor remains fixed so the future-time limit does not move.
    keepalive_base_time: u32,
}

impl StoredSv1Job {
    fn upstream(notify: server_to_client::Notify) -> Self {
        let keepalive_base_time = notify.time.0;
        Self {
            notify,
            keepalive_base_time,
        }
    }
}

/// What the SV1 server keeps for one SV2 channel.
///
/// In aggregated mode, the shared upstream channel, keyed by `AGGREGATED_CHANNEL_ID`, holds the job
/// state and has no owner, while each downstream's own channel only routes to its owner.
#[derive(Default)]
struct ChannelState {
    /// The downstream the channel belongs to.
    owner: Option<DownstreamId>,
    /// The channel's latest `SetNewPrevHash`.
    prevhash: Option<SetNewPrevHashOwned>,
    /// Jobs sent on the channel, kept to validate shares and to build keepalives.
    jobs: Option<Sv1JobStore<StoredSv1Job>>,
}

// A miner can pipeline mining.configure, mining.subscribe, mining.extranonce.subscribe,
// mining.suggest_difficulty, and mining.authorize while its SV2 channel is opening; some BIP 310
// extensions also permit mining.configure to be repeated. Eight messages leave compatibility
// headroom for that setup traffic while preventing an unauthenticated downstream from growing this
// per-connection buffer without bound. The SV1 network reader separately limits each line to 64
// KiB.
const MAX_QUEUED_SV1_HANDSHAKE_MESSAGES: usize = 8;

#[derive(Clone)]
struct Sv1ServerIo {
    sv1_server_to_downstream_sender: SharedMap<DownstreamId, Sender<Sv1ServerEvent>>,
    downstream_to_sv1_server_sender: Sender<(DownstreamId, json_rpc::Message)>,
    downstream_to_sv1_server_receiver: Receiver<(DownstreamId, json_rpc::Message)>,
    channel_manager_receiver: Receiver<MiningOwned>,
    // Where a SubmitSharesExtended came from; `None` for every other message.
    channel_manager_sender: Sender<(MiningOwned, Option<ShareOrigin>)>,
}

#[cfg_attr(not(test), hotpath::measure_all)]
impl Sv1ServerIo {
    fn new(
        channel_manager_receiver: Receiver<MiningOwned>,
        channel_manager_sender: Sender<(MiningOwned, Option<ShareOrigin>)>,
    ) -> Self {
        let (downstream_to_sv1_server_sender, downstream_to_sv1_server_receiver) = unbounded();

        Self {
            sv1_server_to_downstream_sender: SharedMap::new(),
            downstream_to_sv1_server_receiver,
            downstream_to_sv1_server_sender,
            channel_manager_receiver,
            channel_manager_sender,
        }
    }

    fn close(&self) {
        self.channel_manager_sender.close();
        self.downstream_to_sv1_server_sender.close();
        self.channel_manager_receiver.close_and_drain();
        self.downstream_to_sv1_server_receiver.close_and_drain();
        self.sv1_server_to_downstream_sender.retain(|_, sender| {
            sender.close();
            false
        });
    }
}

#[cfg(feature = "monitoring")]
#[derive(Clone)]
pub(crate) struct MinerTelemetryState {
    /// Latest telemetry fetched for each matched SV1 downstream connection.
    pub(crate) telemetry: SharedMap<DownstreamId, MinerTelemetry>,
    /// Miner management IP selected for each matched SV1 downstream connection.
    pub(crate) management_ips: SharedMap<DownstreamId, IpAddr>,
    /// Latest telemetry matching status for each active SV1 downstream connection.
    pub(crate) statuses: SharedMap<DownstreamId, MinerTelemetryStatus>,
}

#[cfg(feature = "monitoring")]
impl MinerTelemetryState {
    fn new() -> Self {
        Self {
            telemetry: SharedMap::new(),
            management_ips: SharedMap::new(),
            statuses: SharedMap::new(),
        }
    }

    fn clear(&self) {
        self.telemetry.clear();
        self.management_ips.clear();
        self.statuses.clear();
    }

    fn remove_downstream(&self, downstream_id: DownstreamId) {
        self.telemetry.remove(&downstream_id);
        self.management_ips.remove(&downstream_id);
        self.statuses.remove(&downstream_id);
    }

    pub(crate) fn telemetry_for(&self, downstream_id: DownstreamId) -> Option<MinerTelemetry> {
        self.telemetry
            .with(&downstream_id, |telemetry| telemetry.clone())
    }

    pub(crate) fn management_ip_for(&self, downstream_id: DownstreamId) -> Option<IpAddr> {
        self.management_ips
            .with(&downstream_id, |management_ip| *management_ip)
    }

    pub(crate) fn status_for(&self, downstream_id: DownstreamId) -> Option<MinerTelemetryStatus> {
        self.statuses.with(&downstream_id, |status| *status)
    }
}

/// Identifies one aggregate `UpdateChannel` within an upstream generation.
type AggregatedUpdateKey = (u64, ChannelId, u32, [u8; 32]);

/// SV1 server that handles connections from SV1 miners.
///
/// This struct manages the SV1 server component of the translator, which:
/// - Accepts connections from SV1 miners
/// - Manages difficulty adjustment for connected miners
/// - Coordinates with the SV2 channel manager for upstream communication
/// - Tracks mining jobs and share submissions
///
/// The server maintains state for multiple downstream connections and implements
/// variable difficulty adjustment based on share submission rates.
#[derive(Clone)]
pub struct Sv1Server {
    sv1_server_io: Sv1ServerIo,
    pub(crate) shares_per_minute: SharesPerMinute,
    pub(crate) listener_addr: SocketAddr,
    pub(crate) config: TranslatorConfig,
    pub(crate) sequence_counter: Arc<AtomicU32>,
    pub(crate) miner_counter: Arc<AtomicU32>,
    pub(crate) keepalive_job_id_counter: Arc<AtomicU32>,
    /// Wall-clock time of the last job appended to the shared aggregated history. This keeps
    /// phased or unreachable downstreams from advancing the shared nTime more than once per
    /// configured keepalive interval.
    aggregated_job_mutation_time: SharedLock<Option<Instant>>,
    /// Last aggregate `UpdateChannel` sent in each generation, so an unchanged aggregate is not
    /// echoed back by the pool and turned into a per-miner `SetTarget` fan-out.
    last_aggregated_update: SharedLock<Option<AggregatedUpdateKey>>,
    pub(crate) downstream_id_factory: Arc<AtomicUsize>,
    pub(crate) request_id_factory: Arc<AtomicU32>,
    pub(crate) downstreams: SharedMap<DownstreamId, Downstream>,
    #[cfg(feature = "monitoring")]
    pub(crate) miner_telemetry: MinerTelemetryState,
    pub(crate) request_id_to_downstream_id: SharedMap<RequestId, DownstreamId>,
    /// When each channel open was sent, for [`CHANNEL_OPEN_TIMEOUT`]. Entries for answered
    /// requests are dropped by the next sweep.
    open_requested_at: SharedMap<RequestId, Instant>,
    /// The state kept for each SV2 channel, see [`ChannelState`].
    channels: SharedMap<ChannelId, ChannelState>,
    pub(crate) vardiff: SharedMap<DownstreamId, VardiffState>,
    pub(crate) mode: TproxyMode,
    user_identity: Arc<RwLock<Option<String>>>,
    /// Outcomes of every share answered since the process started.
    #[cfg(feature = "monitoring")]
    pub(crate) share_totals: Arc<Mutex<stratum_apps::monitoring::Sv1ShareCounts>>,
    /// Accepted shares the channel managers did not send upstream, since the process started.
    #[cfg(feature = "monitoring")]
    pub(crate) share_drops: Arc<Mutex<stratum_apps::monitoring::Sv1ShareDrops>>,
    /// Recent shares that found a block, recorded by the channel managers.
    #[cfg(feature = "monitoring")]
    pub(crate) blocks_found: crate::monitoring::BlocksFound,
    /// The upstream generation currently serving miners, if any. See [`GenerationSlot`].
    generation: Arc<Mutex<GenerationSlot>>,
    generation_control: Option<GenerationControl>,
    hold: HoldState,
}

/// Miners kept connected between upstream generations, and their move onto the next one.
#[derive(Clone, Default)]
struct HoldState {
    /// Set from the end of a generation, when miners are held, until the next one connects.
    holding: Arc<AtomicBool>,
    /// Miners whose channel has yet to be opened on the connected generation, opened at most
    /// [`MAX_CHANNEL_OPENS_IN_FLIGHT`] at a time.
    pending_opens: Arc<Mutex<VecDeque<DownstreamId>>>,
    /// Requests of the channel opens sent from `pending_opens`. A request that is no longer
    /// outstanding is dropped the next time the set is counted.
    queued_opens: Arc<Mutex<HashSet<RequestId>>>,
    /// The part of `queued_opens` sent for held miners, which decides when a re-attach is done.
    held_opens: Arc<Mutex<HashSet<RequestId>>>,
    /// Set from the start of a generation until the channel opens of its held miners have been
    /// answered. Miners that connect meanwhile do not extend it.
    reattaching: Arc<AtomicBool>,
    rejected_shares: Arc<AtomicU64>,
    reattach_counters: Arc<ReattachCounters>,
}

/// What the server loop does after a generation event.
enum GenerationFollowUp {
    None,
    /// Restart the hold keep-alive timer.
    StartHold,
    /// Ask every miner to reconnect, then let the runtime shut down.
    Release,
}

/// Bounds the channel opens sent from the pending queue outstanding at once. In non-aggregated
/// mode each one is an upstream `OpenExtendedMiningChannel`, sent to a pool that has often just
/// restarted. The queue holds the held miners and the miners that reconnected while there was no
/// upstream. Miners that connect once an upstream is up open their channel without waiting, paced
/// by `accept`, and are neither counted nor held back.
const MAX_CHANNEL_OPENS_IN_FLIGHT: usize = 256;

/// How often pending channel opens are sent.
const CHANNEL_OPEN_PACING: Duration = Duration::from_millis(10);

/// How long a channel open may go unanswered before the miner that asked for it is sent
/// `client.reconnect`, freeing its slot.
const CHANNEL_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

/// Which upstream generation the SV1 server is talking to.
///
/// `epoch` changes at every boundary. A message for the channel manager is tagged with the epoch
/// its contents were read under and is only queued, under this lock, while that epoch is still
/// current and connected, and its fallback has not started. [`GenerationEvent::Ended`] advances
/// the epoch under the same lock before discarding the queue, so nothing read from one generation
/// (a channel id, a share, an aggregate) can reach the channel manager of the next, where the
/// same channel id usually belongs to another miner.
#[derive(Debug, Default)]
struct GenerationSlot {
    epoch: u64,
    /// Cancelling it ends the connected generation, before [`GenerationEvent::Ended`] is sent;
    /// `None` between generations.
    fallback_token: Option<CancellationToken>,
}

/// Marks the boundary between upstream generations for the SV1 server, which outlives them.
pub(crate) enum GenerationEvent {
    /// A new channel manager is about to start; cancelling `fallback_token` ends its generation.
    Connected { fallback_token: CancellationToken },
    /// The previous channel manager has exited, so everything it sent is already queued.
    /// `drained` is signalled once nothing of that generation is left queued for the next
    /// channel manager, which must not start before then.
    Ended {
        drained: Option<tokio::sync::oneshot::Sender<()>>,
    },
    /// No upstream will connect within the hold window: ask held miners to reconnect.
    Released,
}

/// How the runtime tells a long-lived SV1 server about upstream generations.
#[derive(Clone)]
struct GenerationControl {
    events: Receiver<GenerationEvent>,
    /// The receiving end of the server's own channel-manager queue, used to discard requests
    /// meant for a generation that has ended.
    to_channel_manager: Receiver<(MiningOwned, Option<ShareOrigin>)>,
}

fn drain_queue<T>(receiver: &Receiver<T>) -> usize {
    std::iter::from_fn(|| receiver.try_recv().ok()).count()
}

/// Next generation event, or pending forever when the server has no generation control.
async fn next_generation_event(control: &Option<GenerationControl>) -> Option<GenerationEvent> {
    match control {
        Some(control) => control.events.recv().await.ok(),
        None => std::future::pending().await,
    }
}

/// Accepts on the listener while it is open; pending forever once it has been closed.
async fn accept(
    listener: &Option<TcpListener>,
) -> std::io::Result<(tokio::net::TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

/// The part of a drain window that disconnects are spread over: the window less a tenth, at most
/// 1s, so the last disconnect lands before [`crate::TranslatorSv2::drain_and_shutdown`]'s
/// deadline instead of racing it.
fn drain_span(window: Duration) -> Duration {
    window - (window / 10).min(Duration::from_secs(1))
}

#[cfg_attr(not(test), hotpath::measure_all)]
impl Sv1Server {
    async fn handle_error_action(
        &self,
        context: &str,
        e: &TproxyError<error::Sv1Server>,
        cancellation_token: &CancellationToken,
    ) -> LoopControl {
        if cancellation_token.is_cancelled() {
            debug!(
                error_kind = ?e.kind,
                "{context} returned an error after shutdown was requested"
            );
            return LoopControl::Continue;
        }

        let generation = self.current_generation();
        if generation
            .as_ref()
            .is_none_or(CancellationToken::is_cancelled)
            && matches!(e.action, Action::Fallback | Action::Reconnect)
        {
            debug!(
                error_kind = ?e.kind,
                "{context} returned an error between upstream generations"
            );
            return LoopControl::Continue;
        }

        match e.action {
            Action::Log => {
                warn!(
                    error_kind = ?e.kind,
                    "{context} returned a log-only error"
                );
                LoopControl::Continue
            }
            Action::Disconnect(downstream_id) => {
                warn!(
                    downstream_id,
                    error_kind = ?e.kind,
                    "{context} requested disconnect; cancelling downstream token"
                );
                // Cleanup only ever fails with `Shutdown` (poisoned lock), so honour it.
                match self.handle_downstream_disconnect(downstream_id).await {
                    Ok(()) => LoopControl::Continue,
                    Err(cleanup_error) => {
                        error!(
                            downstream_id,
                            error_kind = ?cleanup_error.kind,
                            "failed to clean up disconnected downstream; cancelling global token"
                        );
                        cancellation_token.cancel();
                        LoopControl::Break
                    }
                }
            }
            // Only the upstream can request a reconnect; anywhere else it means a fallback. This
            // server outlives the generation it ends.
            Action::Fallback | Action::Reconnect => {
                warn!(
                    error_kind = ?e.kind,
                    "{context} requested fallback"
                );
                if let Some(generation) = generation {
                    generation.cancel();
                }
                LoopControl::Continue
            }
            Action::Shutdown => {
                warn!(
                    error_kind = ?e.kind,
                    "{context} requested shutdown; cancelling global token"
                );
                cancellation_token.cancel();
                LoopControl::Break
            }
        }
    }
    /// Sends a message to downstream(s) for the given channel_id.
    ///
    /// In aggregated mode the channel manager rewrites the job's channel_id to
    /// `AGGREGATED_CHANNEL_ID` before forwarding, which signals a broadcast: send to every
    /// connected downstream.
    async fn send_to_channel(&self, channel_id: ChannelId, msg: Arc<server_to_client::Notify>) {
        if channel_id == AGGREGATED_CHANNEL_ID {
            let mut downstream_senders = Vec::new();
            self.sv1_server_io
                .sv1_server_to_downstream_sender
                .for_each(|downstream_id, sender| {
                    downstream_senders.push((downstream_id, sender.clone()));
                });
            // Broadcast to every connected downstream.
            for (downstream_id, sender) in downstream_senders {
                if let Err(e) = sender.send(Sv1ServerEvent::Notify(msg.clone())).await {
                    warn!(
                        "Failed to send notify to downstream {}: channel closed: {}",
                        downstream_id, e
                    );
                }
            }
        } else {
            // A concrete channel ID targets the single downstream that owns it.
            let Some(downstream_id) = self.channel_owner(channel_id) else {
                return;
            };

            let sender = self
                .sv1_server_io
                .sv1_server_to_downstream_sender
                .get_cloned(&downstream_id);

            let Some(sender) = sender else { return };

            if let Err(e) = sender.send(Sv1ServerEvent::Notify(msg)).await {
                warn!(
                    "Failed to send notify to downstream {}: channel closed: {}",
                    downstream_id, e
                );
            }
        }
    }

    /// Cleans up server state and closes communication channels.
    fn cleanup(&self) {
        self.channels.clear();
        let _ = self.aggregated_job_mutation_time.set(None);
        if self.config.downstream_difficulty_config.enable_vardiff {
            self.vardiff.clear();
        }
        self.downstreams.clear();
        #[cfg(feature = "monitoring")]
        self.miner_telemetry.clear();
        self.request_id_to_downstream_id.clear();
        self.sv1_server_io.close();
    }

    /// Runs `f` while holding the downstream map entry guard.
    ///
    /// Use this when mutations must only happen if the downstream is still
    /// registered in Sv1Server. Keep `f` short: do not perform blocking work,
    /// send messages, await, or re-enter `self.downstreams` inside it.
    #[allow(clippy::result_large_err)]
    pub(crate) fn with_registered_downstream<R, F>(
        &self,
        downstream_id: DownstreamId,
        f: F,
    ) -> TproxyResult<R, error::Sv1Server>
    where
        F: FnOnce(&Downstream) -> TproxyResult<R, error::Sv1Server>,
    {
        match self
            .downstreams
            .with(&downstream_id, |downstream| f(downstream))
        {
            Some(result) => result,
            None => Err(TproxyError::disconnect(
                TproxyErrorKind::DownstreamNotPresent(downstream_id),
                downstream_id,
            )),
        }
    }

    /// Creates a new SV1 server instance.
    ///
    /// # Arguments
    /// * `listener_addr` - The socket address to bind the server to
    /// * `channel_manager_receiver` - Channel to receive messages from the channel manager
    /// * `channel_manager_sender` - Channel to send messages to the channel manager
    /// * `config` - Configuration settings for the translator
    ///
    /// # Returns
    /// A new Sv1Server instance ready to accept connections
    pub fn new(
        listener_addr: SocketAddr,
        channel_manager_receiver: Receiver<MiningOwned>,
        channel_manager_sender: Sender<(MiningOwned, Option<ShareOrigin>)>,
        config: TranslatorConfig,
        mode: TproxyMode,
    ) -> Self {
        let shares_per_minute = config.downstream_difficulty_config.shares_per_minute;
        let sv1_server_io = Sv1ServerIo::new(channel_manager_receiver, channel_manager_sender);
        Self {
            sv1_server_io,
            config,
            listener_addr,
            shares_per_minute,
            miner_counter: Arc::new(AtomicU32::new(0)),
            sequence_counter: Arc::new(AtomicU32::new(1)),
            keepalive_job_id_counter: Arc::new(AtomicU32::new(0)),
            aggregated_job_mutation_time: SharedLock::new(None),
            last_aggregated_update: SharedLock::new(None),
            downstream_id_factory: Arc::new(AtomicUsize::new(1)),
            request_id_factory: Arc::new(AtomicU32::new(1)),
            downstreams: SharedMap::new(),
            #[cfg(feature = "monitoring")]
            miner_telemetry: MinerTelemetryState::new(),
            request_id_to_downstream_id: SharedMap::new(),
            open_requested_at: SharedMap::new(),
            channels: SharedMap::new(),
            vardiff: SharedMap::new(),
            mode,
            user_identity: Arc::new(RwLock::new(None)),
            #[cfg(feature = "monitoring")]
            share_totals: Default::default(),
            #[cfg(feature = "monitoring")]
            share_drops: Default::default(),
            #[cfg(feature = "monitoring")]
            blocks_found: Default::default(),
            generation: Arc::new(Mutex::new(GenerationSlot {
                epoch: 0,
                fallback_token: Some(CancellationToken::new()),
            })),
            generation_control: None,
            hold: HoldState::default(),
        }
    }

    /// Lets the runtime drive upstream generations through `events`, so this server and its
    /// miners outlive any one channel manager. `to_channel_manager` must be the receiving end of
    /// the channel-manager sender given to [`Sv1Server::new`].
    ///
    /// The server starts between generations: requests for the channel manager are dropped and
    /// channel opens wait until the first [`GenerationEvent::Connected`].
    pub(crate) fn with_generation_control(
        mut self,
        events: Receiver<GenerationEvent>,
        to_channel_manager: Receiver<(MiningOwned, Option<ShareOrigin>)>,
    ) -> Self {
        self.generation = Arc::new(Mutex::new(GenerationSlot::default()));
        self.generation_control = Some(GenerationControl {
            events,
            to_channel_manager,
        });
        self
    }

    /// Sets the user identity used for the channels opened from now on.
    pub fn set_user_identity(&self, user_identity: String) {
        *self
            .user_identity
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(user_identity);
    }

    fn user_identity(&self) -> String {
        self.user_identity
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("user identity should exist")
    }

    fn generation_slot(&self) -> std::sync::MutexGuard<'_, GenerationSlot> {
        self.generation.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn current_generation(&self) -> Option<CancellationToken> {
        self.generation_slot().fallback_token.clone()
    }

    /// The current generation epoch, to tag a message whose contents are read now and sent
    /// later. See [`GenerationSlot`].
    pub(crate) fn generation_epoch(&self) -> u64 {
        self.generation_slot().epoch
    }

    /// Sends to the channel manager of the current generation; dropped between generations.
    ///
    /// For the server's own loop, which handles generation events in between messages, so
    /// anything it read belongs to the current epoch. Other tasks use
    /// [`Sv1Server::send_to_channel_manager_in`].
    #[allow(clippy::result_unit_err)]
    fn send_to_channel_manager(
        &self,
        message: (MiningOwned, Option<ShareOrigin>),
    ) -> Result<(), ()> {
        self.send_to_channel_manager_in(self.generation_epoch(), message)
    }

    /// Sends to the channel manager only if generation `epoch` is still current and connected,
    /// and its fallback has not started: that channel manager is going away, and the queue may
    /// be handed to the next one.
    #[allow(clippy::result_unit_err)]
    fn send_to_channel_manager_in(
        &self,
        epoch: u64,
        message: (MiningOwned, Option<ShareOrigin>),
    ) -> Result<(), ()> {
        let slot = self.generation_slot();
        let live = slot
            .fallback_token
            .as_ref()
            .is_some_and(|token| !token.is_cancelled());
        if slot.epoch != epoch || !live {
            drop(slot);
            debug!(
                "Dropping {} for the channel manager of generation {epoch}",
                message.0
            );
            #[cfg(feature = "monitoring")]
            if matches!(message.0, MiningOwned::SubmitSharesExtended(_)) {
                self.count_shares_upstream_gone(1);
            }
            return Ok(());
        }
        // Unbounded, so this never waits while the lock is held.
        self.sv1_server_io
            .channel_manager_sender
            .try_send(message)
            .map_err(|_| ())
    }

    /// Discards what is queued for the channel manager of an ended generation and returns how
    /// many messages that was. The accepted shares among them never reach an upstream, and are
    /// counted as dropped.
    fn discard_unsent(&self, queue: &Receiver<(MiningOwned, Option<ShareOrigin>)>) -> usize {
        let mut discarded = 0;
        let mut shares = 0;
        while let Ok((message, _)) = queue.try_recv() {
            discarded += 1;
            shares += usize::from(matches!(message, MiningOwned::SubmitSharesExtended(_)));
        }
        #[cfg(feature = "monitoring")]
        self.count_shares_upstream_gone(shares);
        #[cfg(not(feature = "monitoring"))]
        let _ = shares;
        discarded
    }

    /// Applies a generation boundary.
    ///
    /// On [`GenerationEvent::Ended`] every message of the ended generation still queued in
    /// either direction is discarded and its channel state is cleared. Miners are then either
    /// held (`upstream_loss_hold_secs > 0`) or disconnected. On [`GenerationEvent::Connected`]
    /// the channel opens that waited for an upstream, held miners included, are queued.
    async fn handle_generation_event(
        &self,
        event: GenerationEvent,
    ) -> TproxyResult<GenerationFollowUp, error::Sv1Server> {
        match event {
            GenerationEvent::Ended { drained } => {
                {
                    let mut slot = self.generation_slot();
                    slot.epoch += 1;
                    slot.fallback_token = None;
                }
                let discarded_from = drain_queue(&self.sv1_server_io.channel_manager_receiver);
                let discarded_to = self.generation_control.as_ref().map_or(0, |control| {
                    self.discard_unsent(&control.to_channel_manager)
                });
                if let Some(drained) = drained {
                    let _ = drained.send(());
                }
                info!(
                    discarded_from,
                    discarded_to, "SV1 server: upstream generation ended"
                );
                self.hold
                    .pending_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clear();
                self.hold
                    .queued_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clear();
                self.hold
                    .held_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clear();
                self.hold.reattaching.store(false, Ordering::Release);
                if self.config.upstream_loss_hold().is_some() {
                    self.hold_miners().await?;
                    return Ok(GenerationFollowUp::StartHold);
                }
                self.clear_generation_state()?;
                self.downstreams
                    .for_each(|_, downstream| downstream.disconnect());
            }
            GenerationEvent::Connected { fallback_token } => {
                {
                    let mut slot = self.generation_slot();
                    slot.epoch += 1;
                    slot.fallback_token = Some(fallback_token);
                }
                let held = self.hold.holding.swap(false, Ordering::AcqRel);
                let waiting = self.downstreams_waiting_for_a_channel()?;
                info!(
                    waiting = waiting.len(),
                    "SV1 server: upstream generation connected"
                );
                self.hold
                    .reattaching
                    .store(held && !waiting.is_empty(), Ordering::Release);
                // Miners that connected while there was no upstream go first: they are the ones
                // that have been waiting longest for a channel.
                let (held_miners, new_miners): (Vec<_>, Vec<_>) = waiting
                    .into_iter()
                    .partition(|downstream_id| self.is_held(*downstream_id));
                self.hold
                    .pending_opens
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .extend(new_miners.into_iter().chain(held_miners));
            }
            GenerationEvent::Released => {
                self.hold.holding.store(false, Ordering::Release);
                return Ok(GenerationFollowUp::Release);
            }
        }
        Ok(GenerationFollowUp::None)
    }

    /// Keeps every miner with an open channel connected without one.
    ///
    /// Each held miner is told through its own event queue, behind everything queued for it by
    /// the ended generation.
    async fn hold_miners(&self) -> TproxyResult<(), error::Sv1Server> {
        let mut held = Vec::new();
        self.downstreams.try_for_each(|downstream_id, downstream| {
            let is_held = downstream
                .downstream_data
                .with(|data| {
                    data.held |= data.channel_id.take().is_some();
                    data.held
                })
                .map_err(TproxyError::<error::Sv1Server>::shutdown)?;
            if is_held {
                held.push(downstream_id);
            }
            Ok::<_, TproxyError<error::Sv1Server>>(())
        })?;
        self.clear_generation_state()?;
        self.hold.holding.store(true, Ordering::Release);
        info!(
            held = held.len(),
            "SV1 server: holding miners until an upstream connects"
        );
        for downstream_id in held {
            self.send_to_downstream(downstream_id, Sv1ServerEvent::Hold);
        }
        Ok(())
    }

    /// Asks every held miner for its next keep-alive job. All of them use the same job-id
    /// counter value, drawn from the counter normal keep-alive jobs use.
    async fn send_hold_keepalives(&self, interval: Duration) {
        let interval_secs = u32::try_from(interval.as_secs()).unwrap_or(u32::MAX);
        let counter = self
            .keepalive_job_id_counter
            .fetch_add(1, Ordering::Relaxed);
        let mut held = Vec::new();
        self.downstreams.for_each(|downstream_id, downstream| {
            if downstream
                .downstream_data
                .with(|data| data.held)
                .unwrap_or(false)
            {
                held.push(downstream_id);
            }
        });
        for downstream_id in held {
            self.send_to_downstream(
                downstream_id,
                Sv1ServerEvent::HoldKeepalive {
                    counter,
                    interval_secs,
                },
            );
        }
    }

    /// Sends `client.reconnect` to every miner whose channel open has gone unanswered for
    /// [`CHANNEL_OPEN_TIMEOUT`], so one lost answer cannot keep it, or a re-attach, waiting.
    fn expire_channel_opens(&self, now: Instant) {
        let mut expired = Vec::new();
        self.open_requested_at.retain(|request_id, requested_at| {
            if !self.request_id_to_downstream_id.contains_key(request_id) {
                return false;
            }
            if now.duration_since(*requested_at) < CHANNEL_OPEN_TIMEOUT {
                return true;
            }
            expired.push(*request_id);
            false
        });
        for request_id in expired {
            let Some((_, downstream_id)) = self.request_id_to_downstream_id.remove(&request_id)
            else {
                continue;
            };
            warn!(
                downstream_id,
                request_id,
                "Channel open unanswered for {CHANNEL_OPEN_TIMEOUT:?}; asking the miner to reconnect"
            );
            if let Some(downstream) = self.downstreams.get_cloned(&downstream_id) {
                downstream.reconnect();
            }
        }
    }

    /// Opens queued channels while fewer than [`MAX_CHANNEL_OPENS_IN_FLIGHT`] of them are
    /// outstanding, then reports a finished re-attach.
    async fn send_pending_channel_opens(&self) -> TproxyResult<(), error::Sv1Server> {
        let mut in_flight = self.opens_in_flight(&self.hold.queued_opens);
        loop {
            if self.current_generation().is_none() {
                return Ok(());
            }
            if in_flight >= MAX_CHANNEL_OPENS_IN_FLIGHT {
                return Ok(());
            }
            let next = self
                .hold
                .pending_opens
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            let Some(downstream_id) = next else {
                break;
            };
            if !self.downstreams.contains_key(&downstream_id) {
                continue;
            }
            let held = self.is_held(downstream_id);
            match self.handle_open_channel_request(downstream_id).await {
                Ok(request_id) => {
                    self.hold
                        .queued_opens
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(request_id);
                    if held {
                        self.hold
                            .held_opens
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(request_id);
                    }
                    in_flight += 1;
                }
                // Only `DownstreamNotPresent`: the miner left after it was queued.
                Err(e) if matches!(e.action, Action::Disconnect(_)) => {}
                Err(e) => return Err(e),
            }
        }
        if self.opens_in_flight(&self.hold.held_opens) == 0
            && self.hold.reattaching.swap(false, Ordering::AcqRel)
        {
            let counters = &self.hold.reattach_counters;
            info!(
                unchanged = counters.unchanged.load(Ordering::Relaxed),
                set_extranonce = counters.set_extranonce.load(Ordering::Relaxed),
                reconnect = counters.reconnect.load(Ordering::Relaxed),
                rejected_shares = self.hold.rejected_shares.load(Ordering::Relaxed),
                "SV1 server: held miners re-attached (totals since start)"
            );
            if self.mode.is_aggregated() && self.config.downstream_difficulty_config.enable_vardiff
            {
                self.send_update_channel_on_downstream_state_change()
                    .await?;
            }
        }
        Ok(())
    }

    /// Whether `downstream_id` is a miner held across a generation boundary.
    fn is_held(&self, downstream_id: DownstreamId) -> bool {
        self.downstreams
            .get_cloned(&downstream_id)
            .and_then(|downstream| downstream.downstream_data.with(|data| data.held).ok())
            .unwrap_or(false)
    }

    /// How many of the channel opens in `opens` are still waiting for an answer.
    fn opens_in_flight(&self, opens: &Mutex<HashSet<RequestId>>) -> usize {
        let mut opens = opens.lock().unwrap_or_else(|e| e.into_inner());
        opens.retain(|request_id| self.request_id_to_downstream_id.contains_key(request_id));
        opens.len()
    }

    fn has_pending_channel_opens(&self) -> bool {
        !self
            .hold
            .pending_opens
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
            || self.hold.reattaching.load(Ordering::Acquire)
    }

    pub(crate) fn is_holding(&self) -> bool {
        self.hold.holding.load(Ordering::Acquire)
    }

    /// Queues `event` for a miner. Its queue is unbounded, so this only fails once the miner is
    /// gone.
    fn send_to_downstream(&self, downstream_id: DownstreamId, event: Sv1ServerEvent) -> bool {
        self.sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&downstream_id)
            .is_some_and(|sender| sender.try_send(event).is_ok())
    }

    /// Clears everything tied to the channels of an upstream generation, including each
    /// miner's channel id, so nothing from it can reach the next channel manager.
    #[allow(clippy::result_large_err)]
    fn clear_generation_state(&self) -> TproxyResult<(), error::Sv1Server> {
        self.channels.clear();
        let _ = self.aggregated_job_mutation_time.set(None);
        let _ = self.last_aggregated_update.set(None);
        self.request_id_to_downstream_id.clear();
        self.open_requested_at.clear();
        self.downstreams.try_for_each(|_, downstream| {
            downstream
                .downstream_data
                .with(|data| data.channel_id = None)
                .map_err(TproxyError::shutdown)
        })
    }

    /// Miners that need a channel on the connected generation: held ones, and ones whose setup
    /// messages are queued for a channel that has not been requested yet.
    #[allow(clippy::result_large_err)]
    fn downstreams_waiting_for_a_channel(
        &self,
    ) -> TproxyResult<Vec<DownstreamId>, error::Sv1Server> {
        let mut waiting = Vec::new();
        self.downstreams.try_for_each(|downstream_id, downstream| {
            let wants_channel = downstream
                .downstream_data
                .with(|data| {
                    data.channel_id.is_none()
                        && (data.held || !data.queued_sv1_handshake_messages.is_empty())
                })
                .map_err(TproxyError::<error::Sv1Server>::shutdown)?;
            if wants_channel {
                waiting.push(downstream_id);
            }
            Ok::<_, TproxyError<error::Sv1Server>>(())
        })?;
        waiting.sort_unstable();
        Ok(waiting)
    }

    /// Starts the SV1 server and begins accepting connections.
    ///
    /// This method:
    /// - Binds to the configured listening address
    /// - Spawns the variable difficulty adjustment loop
    /// - Enters the main event loop to handle:
    ///   - New miner connections
    ///   - Shutdown signals
    ///   - Messages from downstream miners (submit shares)
    ///   - Messages from upstream SV2 channel manager
    ///
    /// The server will continue running until a shutdown signal is received.
    ///
    /// # Arguments
    /// * `cancellation_token` - Global application cancellation token
    /// * `task_manager` - Manager for spawned async tasks
    ///
    /// # Returns
    /// * `Ok(())` - Server shut down gracefully
    /// * `Err(TproxyError)` - Server encountered an error
    pub async fn start(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
        task_manager: Arc<TaskManager>,
    ) -> TproxyResult<(), error::Sv1Server> {
        self.start_with_drain(cancellation_token, CancellationToken::new(), task_manager)
            .await
    }

    /// Like [`Sv1Server::start`], plus a `drain_token`: cancelling it closes the listener and
    /// drains downstreams (see [`Sv1Server::drain_downstreams`]), and the global token is
    /// cancelled once drained.
    pub async fn start_with_drain(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
        drain_token: CancellationToken,
        task_manager: Arc<TaskManager>,
    ) -> TproxyResult<(), error::Sv1Server> {
        info!("Starting SV1 server on {}", self.listener_addr);

        // get the first target for the first set difficulty message
        let first_target: Target = hash_rate_to_target(
            self.config
                .downstream_difficulty_config
                .min_individual_miner_hashrate as f64,
            self.config.downstream_difficulty_config.shares_per_minute as f64,
        )
        .unwrap();

        let vardiff_future = self.clone().spawn_vardiff_loop();

        let keepalive_future = self.clone().spawn_job_keepalive_loop();

        let listener = TcpListener::bind(self.listener_addr).await.map_err(|e| {
            error!("Failed to bind to {}: {}", self.listener_addr, e);
            TproxyError::shutdown(e)
        })?;

        info!("Translator Proxy: listening on {}", self.listener_addr);
        // Dropped when a drain starts, so new connections are refused from then on.
        let mut listener = Some(listener);

        let task_manager_clone = task_manager.clone();
        let vardiff_enabled = self.config.downstream_difficulty_config.enable_vardiff;
        let keepalive_enabled = self
            .config
            .downstream_difficulty_config
            .job_keepalive_interval_secs
            > 0;
        let hold_keepalive_interval = self.config.hold_keepalive_interval();
        let mut hold_keepalive_timer =
            tokio::time::interval(hold_keepalive_interval.unwrap_or(Duration::from_secs(3600)));
        hold_keepalive_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut channel_open_timer = tokio::time::interval(CHANNEL_OPEN_PACING);
        channel_open_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut open_timeout_timer = tokio::time::interval(Duration::from_secs(1));
        open_timeout_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        task_manager_clone.spawn(async move {
            tokio::pin!(vardiff_future);
            tokio::pin!(keepalive_future);
            // Set after a failed accept() to pause accepting until this instant, while the other
            // arms keep relaying for downstreams that are already connected.
            let mut accept_retry_at: Option<tokio::time::Instant> = None;
            // Which of upstream and miner messages goes first when both are ready.
            let mut upstream_turn = true;
            loop {
                // Generation events are handled by this loop only, and every arm below yields
                // only before it reads anything: all its sends are on unbounded channels. So an
                // arm cannot straddle a generation boundary and its sends to the channel manager
                // belong to the current epoch. An await on a bounded channel or async lock inside
                // an arm would break that.
                tokio::select! {
                    biased;
                    // Handle app shutdown signal
                    _ = cancellation_token.cancelled() => {
                        debug!("SV1 Server: received shutdown signal. Exiting.");
                        self.cleanup();
                        break;
                    }

                    // Polled before upstream messages, so a generation boundary is handled
                    // before the first message of the channel manager that follows it.
                    event = next_generation_event(&self.generation_control) => {
                        let Some(event) = event else {
                            debug!("SV1 Server: generation control closed. Exiting.");
                            self.cleanup();
                            break;
                        };
                        match self.handle_generation_event(event).await {
                            Ok(GenerationFollowUp::None) => {}
                            Ok(GenerationFollowUp::StartHold) => hold_keepalive_timer.reset_immediately(),
                            Ok(GenerationFollowUp::Release) => {
                                let span = drain_span(self.config.drain_window());
                                info!(
                                    "SV1 Server: no upstream within the hold window; asking {} miners to reconnect over {:?}",
                                    self.downstreams.len(),
                                    span
                                );
                                let sv1_server = self.clone();
                                let cancellation_token = cancellation_token.clone();
                                task_manager.spawn(async move {
                                    tokio::select! {
                                        _ = cancellation_token.cancelled() => {}
                                        _ = sv1_server.drain_downstreams_with(span, true) => {}
                                    }
                                });
                            }
                            Err(e) => {
                                if let LoopControl::Break = self.handle_error_action(
                                    "Sv1Server::handle_generation_event",
                                    &e,
                                    &cancellation_token,
                                ).await {
                                    self.cleanup();
                                    break;
                                }
                            }
                        }
                    }
                    _ = hold_keepalive_timer.tick(), if hold_keepalive_interval.is_some()
                        && (self.is_holding() || self.hold.reattaching.load(Ordering::Acquire)) => {
                        if let Some(interval) = hold_keepalive_interval {
                            self.send_hold_keepalives(interval).await;
                        }
                    }
                    _ = open_timeout_timer.tick(), if !self.open_requested_at.is_empty() => {
                        // Answers already queued in the channel manager receiver have arrived;
                        // process them before deciding that an open is unanswered. Otherwise a
                        // slow main loop asks its miners to reconnect for an answer it already
                        // has, adding more opens to the backlog.
                        if let LoopControl::Break = self
                            .sweep_channel_opens(first_target, Instant::now(), &cancellation_token)
                            .await
                        {
                            self.cleanup();
                            break;
                        }
                    }
                    _ = channel_open_timer.tick(), if self.has_pending_channel_opens() => {
                        if let Err(e) = self.send_pending_channel_opens().await {
                            if let LoopControl::Break = self.handle_error_action(
                                "Sv1Server::send_pending_channel_opens",
                                &e,
                                &cancellation_token,
                            ).await {
                                self.cleanup();
                                break;
                            }
                        }
                    }
                    _ = drain_token.cancelled(), if listener.is_some() => {
                        listener = None;
                        let span = drain_span(self.config.drain_window());
                        info!(
                            "SV1 Server: drain started, listener closed; disconnecting {} downstreams over {:?}",
                            self.downstreams.len(),
                            span
                        );
                        // Runs across upstream fallbacks: miners dropped by a fallback simply
                        // leave the drain early.
                        let sv1_server = self.clone();
                        let cancellation_token = cancellation_token.clone();
                        task_manager.spawn(async move {
                            tokio::select! {
                                _ = cancellation_token.cancelled() => {}
                                _ = sv1_server.drain_downstreams(span) => {
                                    info!("SV1 Server: all downstreams drained, shutting down");
                                    cancellation_token.cancel();
                                }
                            }
                        });
                    }
                    _ = tokio::time::sleep_until(accept_retry_at.unwrap_or_else(tokio::time::Instant::now)), if accept_retry_at.is_some() => {
                        accept_retry_at = None;
                    }
                    // Upstream and miner messages take turns (see relay_one_message). Accept is
                    // polled after them: new sockets wait while there is work for the miners
                    // already connected.
                    (context, res) = self.relay_one_message(first_target, &mut upstream_turn) => {
                        if let Err(e) = res {
                            if let LoopControl::Break = self.handle_error_action(
                                context,
                                &e,
                                &cancellation_token,
                            ).await {
                                self.cleanup();
                                break;
                            }
                        }
                    }
                    result = accept(&listener), if accept_retry_at.is_none() => {
                        match result {
                            Ok((stream, addr)) => {
                                info!("New SV1 downstream connection from {}", addr);
                                let connection_token = cancellation_token.child_token();
                                // Any client can connect, so its lines are bounded before they are decoded.
                                let connection = ConnectionSV1::new_with_limits(
                                    stream,
                                    connection_token.clone(),
                                    Sv1ReadLimits::untrusted_peer(),
                                ).await;
                                let downstream_id = self.downstream_id_factory.fetch_add(1, Ordering::Relaxed);
                                let (sv1_server_sender, sv1_server_receiver) = async_channel::unbounded();
                                self.sv1_server_io
                                    .sv1_server_to_downstream_sender
                                    .insert(downstream_id, sv1_server_sender);

                                let downstream = Downstream::new(
                                    downstream_id,
                                    connection.sender().clone(),
                                    connection.receiver().clone(),
                                    self.sv1_server_io.downstream_to_sv1_server_sender.clone(),
                                    sv1_server_receiver,
                                    first_target,
                                    Some(self.config.downstream_difficulty_config.min_individual_miner_hashrate),
                                    self.config.max_past_jobs,
                                    #[cfg(feature = "monitoring")]
                                    addr.ip(),
                                    connection_token,
                                )
                                .with_reattach_counters(self.hold.reattach_counters.clone());
                                self.downstreams.insert(downstream_id, downstream.clone());
                                info!("Downstream {} registered successfully (channel will be opened after first message)", downstream_id);

                                let sv1_server = self.clone();
                                let disconnect_cancellation_token = cancellation_token.clone();
                                Downstream::start(
                                    downstream,
                                    cancellation_token.clone(),
                                    task_manager.clone(),
                                    move || async move {
                                        // Cleanup only ever fails with `Shutdown` (poisoned
                                        // lock), so honour it.
                                        if let Err(e) = sv1_server
                                            .handle_downstream_disconnect(downstream_id)
                                            .await
                                        {
                                            error!(
                                                downstream_id,
                                                error_kind = ?e.kind,
                                                "failed to clean up disconnected downstream; cancelling global token"
                                            );
                                            disconnect_cancellation_token.cancel();
                                        }
                                    },
                                );
                            }
                            Err(e) => {
                                warn!("Failed to accept new connection: {:?}", e);
                                // accept() fails without consuming the pending connection when descriptors or
                                // socket buffers run out, so the listener stays readable and an immediate retry
                                // fails again. Pause accepting so the loop neither spins nor floods the log,
                                // without sleeping here, which would also stall the arms below.
                                accept_retry_at = Some(tokio::time::Instant::now() + Duration::from_millis(100));
                            }
                        }
                    }
                    // Safe to poll `&mut` on a future that may complete: this loop only
                    // fails with a shutdown error, which breaks out of the select loop,
                    // so it is never polled again.
                    res = &mut vardiff_future, if vardiff_enabled => {
                        if let Err(e) = res {
                            if let LoopControl::Break = self.handle_error_action(
                                "Sv1Server::spawn_vardiff_loop",
                                &e,
                                &cancellation_token,
                            ).await {
                                self.cleanup();
                                break;
                            }
                        }
                    }
                    // Safe to poll `&mut` on a future that may complete: this loop only
                    // fails with a shutdown error, which breaks out of the select loop,
                    // so it is never polled again.
                    res = &mut keepalive_future, if keepalive_enabled => {
                        if let Err(e) = res {
                            if let LoopControl::Break = self.handle_error_action(
                                "Sv1Server::spawn_job_keepalive_loop",
                                &e,
                                &cancellation_token,
                            ).await {
                                self.cleanup();
                                break;
                            }
                        }
                    }
                }
            }
            debug!("SV1 Server main listener loop exited.");
        });

        Ok(())
    }

    /// Registers a downstream that never sends or receives anything, for tests that only care
    /// whether a miner is connected.
    #[cfg(test)]
    pub(crate) fn insert_idle_downstream(&self, downstream_id: DownstreamId) {
        let (sv1_sender, _sv1_receiver) = unbounded();
        let (_miner_sender, miner_receiver) = unbounded();
        let (_event_sender, event_receiver) = unbounded();
        let hashrate = 1.0e12;
        let downstream = Downstream::new(
            downstream_id,
            sv1_sender,
            miner_receiver,
            self.sv1_server_io.downstream_to_sv1_server_sender.clone(),
            event_receiver,
            hash_rate_to_target(hashrate, 5.0).unwrap(),
            Some(hashrate as Hashrate),
            self.config.max_past_jobs,
            #[cfg(feature = "monitoring")]
            "127.0.0.1".parse().unwrap(),
            CancellationToken::new(),
        );
        self.downstreams.insert(downstream_id, downstream);
    }

    /// Disconnects the downstreams registered when called one at a time, spread evenly across
    /// `window`, then waits until they have all been removed.
    ///
    /// The window is split into one slot per downstream and each disconnect lands at a random
    /// point inside its slot, so miners reconnect elsewhere in a steady trickle instead of all at
    /// once. If `drain_send_reconnect` is set each miner is sent `client.reconnect` first.
    pub(crate) async fn drain_downstreams(&self, window: Duration) {
        self.drain_downstreams_with(window, self.config.drain_send_reconnect)
            .await
    }

    /// [`Sv1Server::drain_downstreams`], with `send_reconnect` deciding whether each miner is
    /// sent `client.reconnect` before its connection is closed.
    pub(crate) async fn drain_downstreams_with(&self, window: Duration, send_reconnect: bool) {
        const POLL: Duration = Duration::from_millis(100);
        let mut ids = self.downstreams.keys();
        ids.sort_unstable();
        let start = tokio::time::Instant::now();
        let slot = window / (ids.len().max(1) as u32);
        let jitter = std::collections::hash_map::RandomState::new();
        for (i, id) in ids.into_iter().enumerate() {
            // Uniform in [0, 1) from a randomly keyed hash; avoids a new dependency for one value.
            let unit =
                (std::hash::BuildHasher::hash_one(&jitter, i) >> 11) as f64 / (1u64 << 53) as f64;
            // Wake early if every miner has already left, so the drain ends with the last one.
            let at = start + slot * i as u32 + slot.mul_f64(unit);
            while tokio::time::Instant::now() < at && !self.downstreams.is_empty() {
                tokio::time::sleep_until(at.min(tokio::time::Instant::now() + POLL)).await;
            }
            if self.downstreams.is_empty() {
                break;
            }
            let Some(downstream) = self.downstreams.get_cloned(&id) else {
                continue;
            };
            info!("Draining downstream {id}");
            if send_reconnect {
                downstream.reconnect();
            } else {
                downstream.disconnect();
            }
        }
        while !self.downstreams.is_empty() {
            tokio::time::sleep(POLL).await;
        }
    }

    /// Handles messages received from downstream SV1 miners.
    ///
    /// This method processes share submissions from miners by:
    /// - Updating variable difficulty counters
    /// - Extracting and validating share data
    /// - Converting SV1 share format to SV2 SubmitSharesExtended
    /// - Forwarding the share to the channel manager for upstream submission
    ///
    /// # Returns
    /// * `Ok(())` - Message processed successfully
    /// * `Err(TproxyError)` - Error processing the message
    #[cfg(test)]
    async fn handle_downstream_message(&self) -> TproxyResult<(), error::Sv1Server> {
        let (downstream_id, downstream_message) = self
            .sv1_server_io
            .downstream_to_sv1_server_receiver
            .recv()
            .await
            .map_err(TproxyError::shutdown)?;
        self.handle_miner_message(downstream_id, downstream_message)
            .await
    }

    /// Processes one message from a miner. Kept separate from the receive so
    /// [`Sv1Server::relay_one_message`] can choose which queue to read first.
    async fn handle_miner_message(
        &self,
        downstream_id: DownstreamId,
        downstream_message: json_rpc::Message,
    ) -> TproxyResult<(), error::Sv1Server> {
        let (channel_id, subscribed, opening, held) =
            match self.with_registered_downstream(downstream_id, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        (
                            data.channel_id,
                            data.session_state.is_subscribed(),
                            !data.queued_sv1_handshake_messages.is_empty(),
                            data.held,
                        )
                    })
                    .map_err(TproxyError::shutdown)
            }) {
                Ok(state) => state,
                Err(e) if matches!(e.kind, TproxyErrorKind::DownstreamNotPresent(_)) => {
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
        // sv1_api owns all wire-shape and parameter validation. Keep the decoded request so the
        // normal handler can execute it later without a second parser or duplicated checks.
        let request = Client2Server::try_from(downstream_message).map_err(|error| {
            TproxyError::disconnect(
                stratum_apps::stratum_core::sv1_api::error::Error::from(error),
                downstream_id,
            )
        })?;
        // A well-formed submit before mining.subscribe is a request-level rejection, not a
        // transport violation. Reply without allocating an upstream channel so the miner can
        // subscribe and retry on the same connection.
        if !subscribed {
            if let Client2Server::Submit(submit) = &request {
                let response = submit
                    .clone()
                    .respond(SubmitOutcome::Rejected(SubmitError::NotSubscribed));
                #[cfg(feature = "monitoring")]
                self.record_share_outcome(downstream_id, &response);
                let downstream_sender = self
                    .with_registered_downstream(downstream_id, |downstream| {
                        Ok(downstream.downstream_io.downstream_sv1_sender.clone())
                    })?;
                downstream_sender
                    .send(response.into())
                    .await
                    .map_err(|error| {
                        error!(
                            "Down: Failed to send not-subscribed response to downstream: {error:?}"
                        );
                        TproxyError::disconnect(TproxyErrorKind::ChannelErrorSender, downstream_id)
                    })?;
                return Ok(());
            }
        }
        // A held miner has no channel until the next upstream generation. Its shares are stale
        // (that channel's jobs will differ) and are rejected at once; anything else waits for
        // the channel like setup traffic does.
        if held {
            if let Client2Server::Submit(submit) = &request {
                self.hold.rejected_shares.fetch_add(1, Ordering::Relaxed);
                let response = submit
                    .clone()
                    .respond(SubmitOutcome::Rejected(SubmitError::JobNotFound));
                #[cfg(feature = "monitoring")]
                self.record_share_outcome(downstream_id, &response);
                let downstream_sender = self
                    .with_registered_downstream(downstream_id, |downstream| {
                        Ok(downstream.downstream_io.downstream_sv1_sender.clone())
                    })?;
                downstream_sender.send(response.into()).await.map_err(|_| {
                    TproxyError::disconnect(TproxyErrorKind::ChannelErrorSender, downstream_id)
                })?;
                return Ok(());
            }
        }
        // Configure is optional; subscribe and authorize may arrive in either order. Ancillary
        // setup requests may follow the opening request. A submit cannot start a session; the
        // not-subscribed case was answered above, while an unauthorized worker is rejected by
        // sv1_api after the channel needed for normal request processing is available.
        let can_start = matches!(
            request,
            Client2Server::Configure(_) | Client2Server::Subscribe(_) | Client2Server::Authorize(_)
        );
        if channel_id.is_none() && !opening && !can_start && !held {
            return Err(TproxyError::disconnect(
                TproxyErrorKind::Sv1RequestBeforeSetup,
                downstream_id,
            ));
        }
        if channel_id.is_none() {
            self.with_registered_downstream(downstream_id, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        if data.queued_sv1_handshake_messages.len()
                            >= MAX_QUEUED_SV1_HANDSHAKE_MESSAGES
                        {
                            return Err(TproxyError::disconnect(
                                TproxyErrorKind::Sv1HandshakeMessageQueueFull,
                                downstream_id,
                            ));
                        }

                        data.queued_sv1_handshake_messages.push(request);
                        Ok(())
                    })
                    .map_err(TproxyError::shutdown)?
            })?;
            if !opening && !held && self.current_generation().is_some() {
                self.handle_open_channel_request(downstream_id).await?;
            }
            debug!("Down: Queuing Sv1 message until channel is established");
            return Ok(());
        }

        self.process_sv1_message(downstream_id, request).await?;

        Ok(())
    }

    /// Processes one SV1 message after its downstream SV2 channel is available.
    ///
    /// Setup progress is recorded immediately after a successful response is queued to the miner.
    /// Pre-subscribe prefix updates are applied in this same server task, so a queued downstream
    /// event cannot change the response prefix during construction. The completion event releases
    /// cached notifications in FIFO order.
    async fn process_sv1_message(
        &self,
        downstream_id: DownstreamId,
        downstream_message: Client2Server,
    ) -> TproxyResult<(), error::Sv1Server> {
        let setup_request = match &downstream_message {
            Client2Server::Subscribe(_) => Some(Sv1SetupRequest::Subscribe),
            Client2Server::Authorize(_) => Some(Sv1SetupRequest::Authorize),
            _ => None,
        };
        #[cfg(feature = "monitoring")]
        let is_submit = matches!(downstream_message, Client2Server::Submit(_));
        let response = self
            .clone()
            .handle_parsed_request(Some(downstream_id), downstream_message)
            .map_err(|e| e.with_sv1_downstream_context(downstream_id));

        match response {
            Ok(Some(response_msg)) => {
                debug!("Down: Sending Sv1 message to downstream: {}", response_msg);
                let accepted = accepts_request(&response_msg);
                // Counted here, where the answer is final: sv1_api rejects some submits (an
                // unauthorized worker, a wrong extranonce2 size) before they reach this server.
                #[cfg(feature = "monitoring")]
                if is_submit {
                    self.record_share_outcome(downstream_id, &response_msg);
                }
                let downstream_sender = self
                    .with_registered_downstream(downstream_id, |downstream| {
                        Ok(downstream.downstream_io.downstream_sv1_sender.clone())
                    })?;
                downstream_sender
                    .send(response_msg.into())
                    .await
                    .map_err(|error| {
                        error!("Down: Failed to send SV1 response to downstream: {error:?}");
                        TproxyError::disconnect(TproxyErrorKind::ChannelErrorSender, downstream_id)
                    })?;

                // Only an accepted subscribe or authorize advances setup, so a rejected authorize
                // never counts the miner in the aggregate.
                if let Some(setup_request) = setup_request.filter(|_| accepted) {
                    let setup_just_completed =
                        self.with_registered_downstream(downstream_id, |downstream| {
                            downstream
                                .downstream_data
                                .with(|data| data.session_state.record_response(setup_request))
                                .map_err(TproxyError::shutdown)
                        })?;
                    if setup_just_completed {
                        let event_sender = self
                            .sv1_server_io
                            .sv1_server_to_downstream_sender
                            .get_cloned(&downstream_id)
                            .ok_or_else(|| {
                                TproxyError::disconnect(
                                    TproxyErrorKind::DownstreamNotPresent(downstream_id),
                                    downstream_id,
                                )
                            })?;
                        event_sender
                            .send(Sv1ServerEvent::SetupComplete)
                            .await
                            .map_err(|error| {
                                error!(
                                    "Down: Failed to queue setup completion for downstream: {error:?}"
                                );
                                TproxyError::disconnect(
                                    TproxyErrorKind::ChannelErrorSender,
                                    downstream_id,
                                )
                            })?;
                        // The aggregate counts a miner only once its setup is complete, so this is
                        // the moment it joins. An answer that runs queued setup messages refreshes
                        // again afterwards; that repeat is identical and is not sent.
                        // A failed refresh is logged, as on disconnect: it must not fail the
                        // miner's own setup.
                        if self.mode.is_aggregated()
                            && self.config.downstream_difficulty_config.enable_vardiff
                            && !self.hold.reattaching.load(Ordering::Acquire)
                        {
                            if let Err(e) =
                                self.send_update_channel_on_downstream_state_change().await
                            {
                                error!(
                                    "Failed to send UpdateChannel after downstream {} completed setup: {:?}",
                                    downstream_id, e
                                );
                            }
                        }
                    }
                }
            }
            Ok(None) => {
                // Message was handled but no response needed
            }
            Err(e) => {
                error!("Down: Error handling downstream message: {:?}", e);
                return Err(e);
            }
        }

        // Check if there's a pending share to send to the Sv1Server
        let pending_share = self.with_registered_downstream(downstream_id, |downstream| {
            downstream
                .downstream_data
                .with(|d| d.pending_share.take())
                .map_err(TproxyError::shutdown)
        })?;
        if let Some(share) = pending_share {
            self.handle_submit_shares(share).await?;
        }

        Ok(())
    }

    /// Handles share submission messages from downstream.
    async fn handle_submit_shares(
        &self,
        message: SubmitShareWithChannelId,
    ) -> TproxyResult<(), error::Sv1Server> {
        // Increment vardiff counter for this downstream (only if vardiff is enabled)
        if self.config.downstream_difficulty_config.enable_vardiff {
            self.vardiff.with_mut(&message.downstream_id, |state| {
                state.increment_shares_since_last_update();
            });
        }

        let job_version = match message.job_version {
            Some(version) => version,
            None => {
                warn!("Received share submission without valid job version, skipping");
                return Ok(());
            }
        };

        // If this is a keepalive job, extract the original upstream job_id from the job_id string
        let mut share = message.share;
        let job_id_str = share.job_id.clone();
        if Self::is_keepalive_job_id(&job_id_str) {
            if let Some(original_job_id) = Self::extract_original_job_id(&job_id_str) {
                debug!(
                    "Extracting original job_id {} from keepalive job_id {}",
                    original_job_id, job_id_str
                );
                share.job_id = original_job_id;
            } else {
                warn!(
                    "Failed to extract original job_id from keepalive job_id {}, rejecting share",
                    job_id_str
                );
                return Ok(());
            }
        }

        // Increment and return the value for this share
        let sequence_number = self.sequence_counter.fetch_add(1, Ordering::SeqCst);

        let submit_share_extended = build_sv2_submit_shares_extended_from_sv1_submit(
            &share,
            message.channel_id,
            sequence_number,
            job_version,
            message.version_rolling_mask,
        )
        .map_err(TproxyError::shutdown)?;

        let (sv1_username, worker_name) = match self.with_registered_downstream(
            message.downstream_id,
            |downstream| {
                downstream
                    .downstream_data
                    .with(|data| (data.sv1_username.clone(), data.sv1_worker_name.clone()))
                    .map_err(TproxyError::shutdown)
            },
        ) {
            Ok(names) => names,
            Err(e) if matches!(e.kind, TproxyErrorKind::DownstreamNotPresent(_)) => {
                warn!(
                    "Downstream {} disconnected before its share could be forwarded; dropping share",
                    message.downstream_id
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let origin = ShareOrigin {
            downstream_id: message.downstream_id,
            sv1_username,
            worker: (!worker_name.is_empty()).then_some(worker_name),
        };

        self.send_to_channel_manager((
            MiningOwned::SubmitSharesExtended(submit_share_extended),
            Some(origin),
        ))
        .map_err(|_| TproxyError::shutdown(TproxyErrorKind::ChannelErrorSender))?;

        Ok(())
    }

    /// Handles channel opening requests from downstream when they send their first message, and
    /// returns the id of the request sent.
    async fn handle_open_channel_request(
        &self,
        downstream_id: DownstreamId,
    ) -> TproxyResult<RequestId, error::Sv1Server> {
        info!(
            "SV1 server: opening extended mining channel for downstream {} after first message",
            downstream_id
        );

        if !self.downstreams.contains_key(&downstream_id) {
            error!(
                "Downstream {} not found when attempting to open channel",
                downstream_id
            );
            return Err(TproxyError::disconnect(
                TproxyErrorKind::DownstreamNotPresent(downstream_id),
                downstream_id,
            ));
        }

        let request_id = self.request_id_factory.fetch_add(1, Ordering::Relaxed);
        self.request_id_to_downstream_id
            .insert(request_id, downstream_id);
        self.open_requested_at.insert(request_id, Instant::now());

        self.forward_pending_open_channel_request(request_id, downstream_id)
            .await?;
        Ok(request_id)
    }

    /// Forwards an open request that has already been registered, removing its mapping if the
    /// request cannot be sent.
    async fn forward_pending_open_channel_request(
        &self,
        request_id: RequestId,
        downstream_id: DownstreamId,
    ) -> TproxyResult<(), error::Sv1Server> {
        if let Err(e) = self
            .open_extended_mining_channel(request_id, downstream_id)
            .await
        {
            self.request_id_to_downstream_id.remove(&request_id);
            return Err(e);
        }

        Ok(())
    }

    /// Handles messages received from the upstream SV2 server via the channel manager.
    ///
    /// This method processes various SV2 messages including:
    /// - OpenExtendedMiningChannelSuccess: Sets up downstream connections
    /// - NewExtendedMiningJob: Converts to SV1 notify messages
    /// - SetNewPrevHash: Updates block template information
    /// - Channel error messages (TODO: implement proper handling)
    ///
    /// # Arguments
    /// * `first_target` - Initial difficulty target for new connections
    ///
    /// # Returns
    /// * `Ok(())` - Message processed successfully
    /// * `Err(TproxyError)` - Error processing the message
    #[cfg(test)]
    async fn handle_upstream_message(
        &self,
        first_target: Target,
    ) -> TproxyResult<(), error::Sv1Server> {
        let message = self
            .sv1_server_io
            .channel_manager_receiver
            .recv()
            .await
            .map_err(TproxyError::shutdown)?;
        self.handle_upstream_mining_message(first_target, message)
            .await
    }

    /// Waits for the next upstream message (jobs, channel-open answers, SetTarget) or miner
    /// message (shares, setup) and processes it, returning the error context with the result.
    ///
    /// The two queues take turns: when both have messages, the one that did not go last goes
    /// first, so neither can starve the other under load. `upstream_turn` holds whose turn it
    /// is; it is updated as soon as a message is received, before any processing. The only await
    /// before that is the receive, which is cancel safe.
    async fn relay_one_message(
        &self,
        first_target: Target,
        upstream_turn: &mut bool,
    ) -> (&'static str, TproxyResult<(), error::Sv1Server>) {
        enum Received {
            Upstream(Result<MiningOwned, async_channel::RecvError>),
            Miner(Result<(DownstreamId, json_rpc::Message), async_channel::RecvError>),
        }
        let upstream = &self.sv1_server_io.channel_manager_receiver;
        let miners = &self.sv1_server_io.downstream_to_sv1_server_receiver;
        let received = if *upstream_turn {
            tokio::select! {
                biased;
                message = upstream.recv() => Received::Upstream(message),
                message = miners.recv() => Received::Miner(message),
            }
        } else {
            tokio::select! {
                biased;
                message = miners.recv() => Received::Miner(message),
                message = upstream.recv() => Received::Upstream(message),
            }
        };
        *upstream_turn = matches!(received, Received::Miner(_));
        match received {
            Received::Upstream(message) => (
                "Sv1Server::handle_upstream_message",
                match message.map_err(TproxyError::shutdown) {
                    Ok(message) => {
                        self.handle_upstream_mining_message(first_target, message)
                            .await
                    }
                    Err(e) => Err(e),
                },
            ),
            Received::Miner(message) => (
                "Sv1Server::handle_downstream_message",
                match message.map_err(TproxyError::shutdown) {
                    Ok((downstream_id, message)) => {
                        self.handle_miner_message(downstream_id, message).await
                    }
                    Err(e) => Err(e),
                },
            ),
        }
    }

    /// Processes one upstream mining message. Kept separate from the receive so the open-timeout
    /// sweep can first process answers that have already arrived but are still queued: an answer
    /// sitting in the channel is not an unanswered open.
    async fn handle_upstream_mining_message(
        &self,
        first_target: Target,
        message: MiningOwned,
    ) -> TproxyResult<(), error::Sv1Server> {
        match message {
            MiningOwned::OpenExtendedMiningChannelSuccess(m) => {
                debug!(
                    "Received OpenExtendedMiningChannelSuccess for channel id: {}",
                    m.channel_id
                );
                let downstream_id = self.request_id_to_downstream_id.remove(&m.request_id);

                let Some((_, downstream_id)) = downstream_id else {
                    // A setup error may disconnect the miner while its channel is opening. If the
                    // success races with that cleanup, release the resulting unclaimed channel.
                    // Do not close a channel already routed by an earlier success.
                    if self.channel_owner(m.channel_id).is_none() {
                        self.send_to_channel_manager((
                            MiningOwned::CloseChannel(CloseChannelOwned {
                                channel_id: m.channel_id,
                                reason_code: Str0255Owned::try_from(
                                    "downstream disconnected".to_string(),
                                )
                                .unwrap(),
                            }),
                            None,
                        ))
                        .map_err(|_| TproxyError::shutdown(TproxyErrorKind::ChannelErrorSender))?;
                    }
                    return Err(TproxyError::log(TproxyErrorKind::RequestIdNotFound(
                        m.request_id,
                    )));
                };
                let initial_target = Target::from_le_bytes(m.target.to_array());
                let vardiff_enabled = self.config.downstream_difficulty_config.enable_vardiff;
                let upstream_hashrate = if vardiff_enabled {
                    None
                } else {
                    self.hashrate_from_upstream_target(initial_target)
                };
                let extranonce1: Extranonce = m
                    .extranonce_prefix
                    .to_owned_bytes()
                    .try_into()
                    .map_err(TproxyError::fallback)?;
                let extranonce2_len: usize = m.extranonce_size.into();
                let epoch = self.generation_epoch();
                let downstream_setup =
                    self.with_registered_downstream(downstream_id, |downstream| {
                        // A held miner already has an extranonce; its own task compares it with
                        // the new one, behind any change still queued for it.
                        let reattach = downstream
                            .downstream_data
                            .with(|d| {
                                let reattach = std::mem::take(&mut d.held);
                                if !reattach {
                                    d.extranonce1 = extranonce1.clone();
                                    d.extranonce2_len = extranonce2_len;
                                } else {
                                    // Jobs broadcast while the miner was held were recorded
                                    // with the extranonce the miner was told; shares on them
                                    // cannot be credited under a different one. That is
                                    // compared, not `extranonce1`, which the miner's task only
                                    // resets to it once it has processed `Hold`.
                                    let (told, told_len) =
                                        d.miner_extranonce.clone().unwrap_or_else(|| {
                                            (d.extranonce1.clone(), d.extranonce2_len)
                                        });
                                    if told != extranonce1 || told_len != extranonce2_len {
                                        d.job_validation_contexts.clear();
                                    }
                                }
                                d.channel_id = Some(m.channel_id);
                                d.channel_epoch = epoch;
                                // Set the initial upstream target from
                                // OpenExtendedMiningChannelSuccess
                                d.set_upstream_target(initial_target, downstream_id);
                                if vardiff_enabled {
                                    // Vardiff starts from the configured minimum hashrate; a
                                    // re-attached miner keeps the target it had learned.
                                    if !reattach {
                                        d.desired_target = Some(first_target);
                                    }
                                } else if let Some(hashrate) = upstream_hashrate {
                                    // Without vardiff the upstream sets the difficulty, so
                                    // the reported hashrate is the one its target implies.
                                    d.hashrate = Some(hashrate);
                                }
                                reattach
                            })
                            .map_err(TproxyError::shutdown)?;

                        let queued_messages = downstream
                            .downstream_data
                            .with(|d| std::mem::take(&mut d.queued_sv1_handshake_messages))
                            .map_err(TproxyError::shutdown)?;
                        self.channels.with_mut_or_default(m.channel_id, |channel| {
                            channel.owner = Some(downstream_id)
                        });

                        Ok((queued_messages, reattach))
                    });

                match downstream_setup {
                    Ok((queued_messages, reattach)) => {
                        // A downstream starts contributing shares only after its SV2 channel is
                        // open. Register vardiff at the same lifecycle boundary so the periodic
                        // update does not include a miner that is still opening its channel.
                        if vardiff_enabled {
                            let vardiff =
                                VardiffState::new().expect("Failed to create vardiffstate");
                            self.vardiff.insert(downstream_id, vardiff);
                        }

                        if reattach
                            && !self.send_to_downstream(
                                downstream_id,
                                Sv1ServerEvent::Reattach {
                                    extranonce1,
                                    extranonce2_len,
                                },
                            )
                        {
                            return Err(TproxyError::disconnect(
                                TproxyErrorKind::ChannelErrorSender,
                                downstream_id,
                            ));
                        }

                        // Queue the initial difficulty before replaying the setup messages:
                        // completing setup releases any job cached while the channel was opening,
                        // and that job must reach the miner with its difficulty. A re-attached
                        // miner is advertised the difficulty again, bounded by the new upstream's
                        // target.
                        self.update_difficulty(downstream_id)?;

                        // Process all queued messages now that channel is established
                        if !queued_messages.is_empty() {
                            info!(
                                "Processing {} queued Sv1 messages for downstream {}",
                                queued_messages.len(),
                                downstream_id
                            );

                            for message in queued_messages {
                                self.process_sv1_message(downstream_id, message).await?;
                            }
                        }

                        // Opening a downstream changes the aggregate just like disconnecting one.
                        // Refresh it now so the newly active hashrate is not left out until the
                        // next vardiff update. A re-attach refreshes it once, when its held miners
                        // have been answered, or at the next vardiff tick
                        // if that takes longer.
                        // Only a miner that has finished setup counts in the aggregate, so the
                        // open changes it only if the queued setup completed just now (that
                        // completion already refreshed; this repeat is identical and is not
                        // sent). A miner still in setup, such as a probe, refreshes nothing.
                        let counted = self
                            .downstreams
                            .with(&downstream_id, |downstream| {
                                downstream
                                    .downstream_data
                                    .with(|d| d.session_state.setup_complete())
                                    .unwrap_or(true)
                            })
                            .unwrap_or(false);
                        if self.mode.is_aggregated()
                            && vardiff_enabled
                            && counted
                            && !self.hold.reattaching.load(Ordering::Acquire)
                        {
                            self.send_update_channel_on_downstream_state_change()
                                .await?;
                        }
                    }
                    Err(e) => {
                        if matches!(e.kind, TproxyErrorKind::DownstreamNotPresent(_)) {
                            error!("Downstream not found for downstream_id: {}", downstream_id);
                            let reason_code =
                                Str0255Owned::try_from("downstream disconnected".to_string())
                                    .unwrap();
                            self.send_to_channel_manager((
                                MiningOwned::CloseChannel(CloseChannelOwned {
                                    channel_id: m.channel_id,
                                    reason_code,
                                }),
                                None,
                            ))
                            .map_err(|_| {
                                TproxyError::shutdown(TproxyErrorKind::ChannelErrorSender)
                            })?;
                        } else {
                            return Err(e);
                        }
                    }
                }
            }

            MiningOwned::OpenMiningChannelError(m) => {
                warn!(
                    request_id = m.request_id,
                    error_code = %m.error_code.as_utf8_or_hex(),
                    "Channel manager rejected downstream channel request"
                );
                let downstream_id = self.request_id_to_downstream_id.remove(&m.request_id);
                let Some((_, downstream_id)) = downstream_id else {
                    return Err(TproxyError::log(TproxyErrorKind::RequestIdNotFound(
                        m.request_id,
                    )));
                };
                return Err(TproxyError::disconnect(
                    TproxyErrorKind::OpenMiningChannelError,
                    downstream_id,
                ));
            }

            MiningOwned::NewExtendedMiningJob(m) => {
                debug!(
                    "Received NewExtendedMiningJob for channel id: {}",
                    m.channel_id
                );
                let job_channel_id = if self.mode.is_aggregated() {
                    AGGREGATED_CHANNEL_ID
                } else {
                    m.channel_id
                };
                // Clone the prevhash immediately so shared map access is not held across .await.
                if let Some(prevhash) = self
                    .channels
                    .with(&job_channel_id, |channel| channel.prevhash.clone())
                    .flatten()
                {
                    let clean_jobs = m.job_id == prevhash.job_id;
                    let notify = build_sv1_notify_from_sv2(prevhash, m.clone(), clean_jobs)
                        .map_err(TproxyError::shutdown)?;

                    // A late joiner starts from the current shared work, including any rolled
                    // nTime. Its bootstrap initializes only that miner's view, without mutating
                    // the aggregate history or restarting the shared keepalive interval.
                    if self.mode.is_aggregated() && m.channel_id != AGGREGATED_CHANNEL_ID {
                        if let Some(current) = self.get_last_job(AGGREGATED_CHANNEL_ID) {
                            let mut current = current.notify;
                            let original_job_id = Self::extract_original_job_id(&current.job_id)
                                .unwrap_or_else(|| current.job_id.clone());
                            if original_job_id != m.job_id.to_string() {
                                warn!(
                                    channel_id = m.channel_id,
                                    job_id = m.job_id,
                                    active_job_id = %current.job_id,
                                    "Ignoring bootstrap that does not match the shared active job"
                                );
                                return Ok(());
                            }
                            current.clean_jobs = true;
                            self.send_to_channel(m.channel_id, current.into()).await;
                            return Ok(());
                        }
                    }

                    // Real upstream jobs and generated keepalives share one history. Serialize
                    // their mutations and restart the shared interval only when that history
                    // advances. A bootstrap can also seed an otherwise empty history.
                    let resets_job_history = clean_jobs
                        && (self.mode.is_non_aggregated() || m.channel_id == AGGREGATED_CHANNEL_ID);
                    let store_notify =
                        || self.store_job(job_channel_id, &notify, resets_job_history);
                    let stored =
                        if self.mode.is_aggregated() && m.channel_id == AGGREGATED_CHANNEL_ID {
                            self.aggregated_job_mutation_time
                                .with(|last_mutation| {
                                    let stored = store_notify();
                                    *last_mutation = Some(Instant::now());
                                    stored
                                })
                                .map_err(TproxyError::shutdown)?
                        } else {
                            store_notify()
                        };
                    if !stored {
                        debug!(
                            channel_id = m.channel_id,
                            "Ignoring NewExtendedMiningJob for a closed channel"
                        );
                        return Ok(());
                    }

                    let notify_msg = Arc::new(notify);
                    // Normal aggregated jobs carry AGGREGATED_CHANNEL_ID and are broadcast. A
                    // bootstrap job for a late joiner carries that downstream's channel ID and
                    // must only be delivered to that miner.
                    self.send_to_channel(m.channel_id, notify_msg).await;
                }
            }

            MiningOwned::SetNewPrevHash(m) => {
                debug!("Received SetNewPrevHash for channel id: {}", m.channel_id);
                if !self.store_prevhash(&m) {
                    debug!(
                        channel_id = m.channel_id,
                        "Ignoring SetNewPrevHash for a channel without a downstream"
                    );
                }
            }

            MiningOwned::SetTarget(m) => {
                self.handle_set_target_message(m).await?;
            }
            MiningOwned::CloseChannel(m) => {
                self.disconnect_downstream_for_upstream_close(m.channel_id)?;
            }
            MiningOwned::SetExtranoncePrefix(m) => {
                self.handle_upstream_extranonce_change(m).await?;
            }
            // Guaranteed unreachable: the channel manager only forwards valid,
            // pre-filtered messages, so no other variants can arrive here.
            _ => unreachable!("Invalid message: should have been filtered earlier"),
        }

        Ok(())
    }

    /// Whether a generation event is waiting for the main loop's generation arm.
    fn generation_event_pending(&self) -> bool {
        self.generation_control
            .as_ref()
            .is_some_and(|control| !control.events.is_empty())
    }

    /// Processes the upstream messages that had already arrived when the open-timeout sweep
    /// started, so an answer queued behind other upstream traffic is not expired as unanswered.
    ///
    /// - Bounded: it takes at most the messages queued at the start. Anything that arrives while
    ///   it runs waits for the main loop, so a busy upstream cannot keep the sweep (and the loop)
    ///   here.
    /// - Stops at a generation boundary: if a generation event is pending, the rest is left for
    ///   the main loop, whose generation arm is polled first. No message after the boundary is
    ///   handled in the context of the generation that ended.
    /// - Every error goes through [`Sv1Server::handle_error_action`] as the main loop's upstream
    ///   arm would handle it. A log-only error does not stop the drain, and a fallback, disconnect
    ///   or shutdown is acted on even after an earlier log-only error.
    async fn drain_pending_upstream_messages(
        &self,
        first_target: Target,
        cancellation_token: &CancellationToken,
    ) -> LoopControl {
        self.drain_pending_upstream_messages_with(first_target, cancellation_token, || {})
            .await
    }

    /// [`Sv1Server::drain_pending_upstream_messages`], calling `after_each` after every message
    /// it handles. Tests use it to enqueue upstream messages while the drain runs.
    async fn drain_pending_upstream_messages_with(
        &self,
        first_target: Target,
        cancellation_token: &CancellationToken,
        mut after_each: impl FnMut(),
    ) -> LoopControl {
        let queued = self.sv1_server_io.channel_manager_receiver.len();
        for _ in 0..queued {
            if self.generation_event_pending() {
                break;
            }
            let Ok(message) = self.sv1_server_io.channel_manager_receiver.try_recv() else {
                break;
            };
            let result = self
                .handle_upstream_mining_message(first_target, message)
                .await;
            after_each();
            if let Err(e) = result {
                if let LoopControl::Break = self
                    .handle_error_action(
                        "Sv1Server::drain_pending_upstream_messages",
                        &e,
                        cancellation_token,
                    )
                    .await
                {
                    return LoopControl::Break;
                }
            }
        }
        LoopControl::Continue
    }

    /// Processes answers that have already arrived, then expires the opens that are still
    /// genuinely unanswered. An error from one queued message never skips the expiry pass, so a
    /// lost answer still times out in a reconnect storm full of unknown-request answers. The
    /// expiry is skipped only when a generation event is pending: that generation's opens are
    /// cleared by [`Sv1Server::clear_generation_state`], and the next sweep runs after it.
    async fn sweep_channel_opens(
        &self,
        first_target: Target,
        now: Instant,
        cancellation_token: &CancellationToken,
    ) -> LoopControl {
        if let LoopControl::Break = self
            .drain_pending_upstream_messages(first_target, cancellation_token)
            .await
        {
            return LoopControl::Break;
        }
        if !self.generation_event_pending() {
            self.expire_channel_opens(now);
        }
        LoopControl::Continue
    }

    /// Disconnects the SV1 miner whose dedicated SV2 channel was closed by the upstream.
    ///
    /// The channel association is cleared before cancellation so the downstream task's normal
    /// cleanup does not echo a `CloseChannel` back to an upstream that already closed it.
    #[allow(clippy::result_large_err)]
    fn disconnect_downstream_for_upstream_close(
        &self,
        channel_id: ChannelId,
    ) -> TproxyResult<(), error::Sv1Server> {
        let Some(downstream_id) = self
            .channels
            .remove(&channel_id)
            .and_then(|(_, channel)| channel.owner)
        else {
            warn!(
                channel_id,
                "No active SV1 downstream found for upstream-closed channel"
            );
            return Ok(());
        };

        let Some(result) = self.downstreams.with(&downstream_id, |downstream| {
            downstream
                .downstream_data
                .with(|data| {
                    if data.channel_id == Some(channel_id) {
                        data.channel_id = None;
                    }
                })
                .map_err(TproxyError::shutdown)?;
            downstream.disconnect();
            Ok(())
        }) else {
            warn!(
                downstream_id,
                channel_id, "SV1 downstream disappeared while processing upstream CloseChannel"
            );
            return Ok(());
        };

        result
    }

    /// Orders a job's prefix against subscribe-response construction in this server task.
    ///
    /// Before subscription, update the response fields synchronously. The queued event must not
    /// apply them again: newer updates may already be reflected in the response. After
    /// subscription, the downstream applies the prefix in FIFO order and checks support when
    /// delivering its job.
    async fn handle_upstream_extranonce_change(
        &self,
        message: stratum_apps::stratum_core::mining_sv2::SetExtranoncePrefixOwned,
    ) -> TproxyResult<(), error::Sv1Server> {
        let channel_id = message.channel_id;
        let Some(downstream_id) = self.channel_owner(channel_id) else {
            warn!(
                channel_id,
                "No active SV1 downstream found for changed extranonce prefix"
            );
            return Ok(());
        };

        let Some(downstream) = self.downstreams.get_cloned(&downstream_id) else {
            warn!(
                downstream_id,
                channel_id, "SV1 downstream disappeared while processing SetExtranoncePrefix"
            );
            return Ok(());
        };

        let extranonce2_len = downstream
            .downstream_data
            .with(|data| data.extranonce2_len)
            .map_err(TproxyError::shutdown)?;

        let extranonce1: Extranonce = message
            .extranonce_prefix
            .to_owned_bytes()
            .try_into()
            .map_err(TproxyError::fallback)?;
        let notify_miner = downstream
            .downstream_data
            .with(|data| {
                data.pending_set_extranonce_notifications =
                    data.pending_set_extranonce_notifications.saturating_add(1);
                data.keepalive_timer_anchor = None;
                let notify_miner = data.session_state.is_subscribed();
                if !notify_miner {
                    data.extranonce1 = extranonce1.clone();
                    data.extranonce2_len = extranonce2_len;
                }
                notify_miner
            })
            .map_err(TproxyError::shutdown)?;

        let notification = server_to_client::SetExtranonce {
            extra_nonce1: extranonce1,
            extra_nonce2_size: extranonce2_len,
        };
        self.sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&downstream_id)
            .ok_or_else(|| {
                TproxyError::disconnect(
                    TproxyErrorKind::DownstreamNotPresent(downstream_id),
                    downstream_id,
                )
            })?
            .send(Sv1ServerEvent::SetExtranonce {
                message: notification,
                notify_miner,
            })
            .await
            .map_err(|error| {
                error!(
                    downstream_id,
                    channel_id, "Failed to queue mining.set_extranonce: {error:?}"
                );
                TproxyError::disconnect(TproxyErrorKind::ChannelErrorSender, downstream_id)
            })
    }

    /// Opens an extended mining channel for a downstream connection.
    ///
    /// This method initiates the SV2 channel setup process by:
    /// - Calculating the initial target based on configuration
    /// - Generating a unique user identity for the miner
    /// - Creating an OpenExtendedMiningChannel message
    /// - Sending the request to the channel manager
    ///
    /// # Arguments
    /// * `downstream` - The downstream connection to set up a channel for
    ///
    /// # Returns
    /// * `Ok(())` - Channel setup request sent successfully
    /// * `Err(TproxyError)` - Error setting up the channel
    async fn open_extended_mining_channel(
        &self,
        request_id: RequestId,
        downstream_id: DownstreamId,
    ) -> TproxyResult<(), error::Sv1Server> {
        let config = &self.config.downstream_difficulty_config;
        if !self.downstreams.contains_key(&downstream_id) {
            warn!(
                "Downstream {} disconnected before channel could be opened, skipping",
                downstream_id
            );
            return Err(TproxyError::disconnect(
                TproxyErrorKind::DownstreamNotPresent(downstream_id),
                downstream_id,
            ));
        }

        let (miner_id, held_hashrate) =
            self.with_registered_downstream(downstream_id, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        let miner_id = *data.miner_id.get_or_insert_with(|| {
                            self.miner_counter.fetch_add(1, Ordering::SeqCst) + 1
                        });
                        (miner_id, data.held.then_some(data.hashrate).flatten())
                    })
                    .map_err(TproxyError::shutdown)
            })?;
        // A re-attached miner keeps the hashrate vardiff learned for it, so the pool's view of
        // it matches the difficulty it keeps working at. Only a usable one is carried over.
        let hashrate = held_hashrate
            .filter(|hashrate| hashrate.is_finite() && *hashrate > 0.0)
            .unwrap_or(config.min_individual_miner_hashrate) as f64;
        let shares_per_min = config.shares_per_minute as f64;
        let min_extranonce_size = self.config.downstream_extranonce2_size;
        let vardiff_enabled = config.enable_vardiff;

        let max_target = if vardiff_enabled {
            hash_rate_to_target(hashrate, shares_per_min)
                .or_else(|_| {
                    hash_rate_to_target(config.min_individual_miner_hashrate as f64, shares_per_min)
                })
                .unwrap()
        } else {
            // If translator doesn't manage vardiff, we rely on upstream to do that,
            // so we give it more freedom by setting max_target to maximum possible value
            Target::from_le_bytes([0xff; 32])
        };

        let user_identity = self.user_identity();
        // SRI patterns use `/`-delimited segments for payout mode parsing, so appending
        // a suffix would break pool-side validation.
        // See: https://github.com/stratum-mining/sv2-apps/issues/369
        let user_identity = if user_identity.starts_with("sri/") {
            user_identity.clone()
        } else {
            format!("{user_identity}.miner{miner_id}")
        };

        let open_channel_msg = build_sv2_open_extended_mining_channel(
            request_id,
            user_identity.clone(),
            hashrate as Hashrate,
            max_target,
            min_extranonce_size,
        )
        .map_err(TproxyError::shutdown)?;

        self.send_to_channel_manager((
            MiningOwned::OpenExtendedMiningChannel(open_channel_msg),
            None,
        ))
        .map_err(|_| TproxyError::shutdown(TproxyErrorKind::ChannelErrorSender))?;

        Ok(())
    }

    /// Handles cleanup when a downstream connection disconnects.
    ///
    /// This method should be called from the main loop when a `State::DownstreamShutdown`
    /// status message is received. It:
    /// - Removes the downstream from the downstreams map
    /// - Removes vardiff state (if enabled)
    /// - Sends UpdateChannel if needed (aggregated mode with vardiff)
    /// - Sends CloseChannel message to ChannelManager (non-aggregated mode)
    ///
    /// # Arguments
    /// * `downstream_id` - The ID of the downstream that disconnected
    pub async fn handle_downstream_disconnect(
        &self,
        downstream_id: DownstreamId,
    ) -> TproxyResult<(), error::Sv1Server> {
        // Runs in the miner's own task, so a generation boundary can pass while it does. What it
        // tells the channel manager is read now and must not reach a later one.
        let epoch = self.generation_epoch();
        self.handle_downstream_disconnect_in(epoch, downstream_id)
            .await
    }

    /// [`Sv1Server::handle_downstream_disconnect`], telling only the channel manager of
    /// generation `epoch` about it.
    async fn handle_downstream_disconnect_in(
        &self,
        epoch: u64,
        downstream_id: DownstreamId,
    ) -> TproxyResult<(), error::Sv1Server> {
        if self.config.downstream_difficulty_config.enable_vardiff {
            self.vardiff.remove(&downstream_id);
        }
        #[cfg(feature = "monitoring")]
        self.miner_telemetry.remove_downstream(downstream_id);
        self.sv1_server_io
            .sv1_server_to_downstream_sender
            .remove(&downstream_id);

        // Read before removal: only a downstream the aggregate counted (channel open and setup
        // complete) changes it by leaving. A probe or a miner that never finished setup does not.
        let was_counted = self
            .downstreams
            .with(&downstream_id, |downstream| {
                downstream
                    .downstream_data
                    .with(|d| d.channel_id.is_some() && d.session_state.setup_complete())
                    .unwrap_or(true)
            })
            .unwrap_or(false);
        let current_downstream = self.downstreams.remove(&downstream_id);
        self.request_id_to_downstream_id
            .retain(|_, id| *id != downstream_id);

        if let Some((downstream_id, downstream)) = current_downstream {
            info!(
                "🔌 Downstream: {downstream_id} disconnected and removed from sv1 server downstreams"
            );
            // In aggregated mode, send UpdateChannel to reflect the new state (only if vardiff
            // enabled and the downstream was part of the aggregate)
            if self.config.downstream_difficulty_config.enable_vardiff && was_counted {
                if let Err(e) = self.send_update_channel_on_downstream_state_change_in(epoch) {
                    error!(
                        "Failed to send UpdateChannel after downstream {} disconnect: {:?}",
                        downstream_id, e
                    );
                }
            }

            let (channel_id, channel_epoch) = downstream
                .downstream_data
                .with(|d| (d.channel_id, d.channel_epoch))
                .map_err(TproxyError::shutdown)?;
            if let Some(channel_id) = channel_id {
                // The channel is the downstream's own: dropping its entry releases its job
                // state in non-aggregated mode, and never touches the shared aggregated channel.
                // The id may already belong to another miner's channel in a later generation.
                self.channels.remove_if(&channel_id, |_, channel| {
                    channel.owner == Some(downstream_id)
                });
                // Send `CloseChannel` to the channel manager in both modes so
                // it can free the per-downstream `ExtendedChannel` (and, in
                // aggregated mode, the allocator-minted `ExtranoncePrefix`
                // bitmap slot owned by that channel). The ChannelManager
                // only forwards the `CloseChannel` upstream in non-aggregated mode;
                // in aggregated mode the upstream channel is shared across
                // all downstreams and must stay open.
                info!("Sending CloseChannel message: {channel_id} for downstream: {downstream_id}");
                let reason_code =
                    Str0255Owned::try_from("downstream disconnected".to_string()).unwrap();
                // Tagged with the generation the channel belongs to, which can be later than
                // `epoch` if the miner re-attached in between.
                _ = self.send_to_channel_manager_in(
                    channel_epoch,
                    (
                        MiningOwned::CloseChannel(CloseChannelOwned {
                            channel_id,
                            reason_code,
                        }),
                        None,
                    ),
                );
            }
        }
        Ok(())
    }

    /// Spawns the job keepalive loop that sends periodic mining.notify messages.
    ///
    /// This prevents SV1 miners from timing out when there are no new jobs received from the
    /// upstream for a while.
    async fn spawn_job_keepalive_loop(self: Arc<Self>) -> TproxyResult<(), error::Sv1Server> {
        let keepalive_interval_secs = self
            .config
            .downstream_difficulty_config
            .job_keepalive_interval_secs;

        let check_interval =
            Duration::from_secs(keepalive_interval_secs as u64 / 2).max(Duration::from_secs(5));
        info!(
            "Starting job keepalive loop with interval of {} seconds",
            keepalive_interval_secs
        );

        loop {
            tokio::time::sleep(check_interval).await;
            self.send_keepalive_jobs(keepalive_interval_secs).await?;
        }
    }

    /// Sends work only to miners whose individual keepalive interval has elapsed.
    /// Aggregated miners reuse the latest shared job between wall-clock-bounded mutations.
    async fn send_keepalive_jobs(
        &self,
        keepalive_interval_secs: u16,
    ) -> TproxyResult<(), error::Sv1Server> {
        let interval = Duration::from_secs(keepalive_interval_secs as u64);
        let mut keepalive_targets = Vec::new();
        self.downstreams.try_for_each(|downstream_id, downstream| {
            let keepalive_target = downstream
                .downstream_data
                .with(|d| {
                    // Only send keepalive if:
                    // 1. Handshake is complete
                    // 2. Enough time has passed since last job
                    let handshake_complete = d.session_state.is_ready();

                    if !handshake_complete {
                        return None;
                    }

                    let last_time = d.keepalive_timer_anchor?;
                    if last_time.elapsed() < interval {
                        return None;
                    }

                    // Keepalive eligibility implies an established channel, so the pre-channel
                    // `None` never reaches the keepalive layer.
                    Some((downstream_id, d.channel_id?))
                })
                .map_err(TproxyError::shutdown)?;
            if let Some(keepalive_target) = keepalive_target {
                keepalive_targets.push(keepalive_target);
            }
            Ok::<(), TproxyError<error::Sv1Server>>(())
        })?;

        if keepalive_targets.is_empty() {
            return Ok(());
        }

        if self.mode.is_aggregated() {
            // Every aggregated downstream shares one job history. Gate mutation on aggregate-wide
            // wall time so phase-offset or unreachable miners cannot advance nTime on each poll.
            let notify = self
                .aggregated_job_mutation_time
                .with(|last_mutation| {
                    if last_mutation.is_some_and(|last_mutation| last_mutation.elapsed() < interval)
                    {
                        // A fresh upstream job is already queued to every miner. Only
                        // keepalives need selective replay to miners becoming due later.
                        return self
                            .get_last_job(AGGREGATED_CHANNEL_ID)
                            .map(|job| job.notify)
                            .filter(|job| Self::is_keepalive_job_id(&job.job_id));
                    }
                    let notify =
                        self.create_keepalive_job(AGGREGATED_CHANNEL_ID, keepalive_interval_secs)?;
                    *last_mutation = Some(Instant::now());
                    Some(notify)
                })
                .map_err(TproxyError::shutdown)?;
            let Some(notify) = notify else {
                return Ok(());
            };

            // A shared job need not reach every miner at once. Each recipient's own
            // delivery resets its deadline; reuse does not restart the shared mutation gate.
            for (downstream_id, _) in keepalive_targets {
                self.send_keepalive_to_downstream(downstream_id, notify.clone())
                    .await?;
            }
        } else {
            // Non-aggregated downstreams have independent job histories and therefore need one
            // mutation per channel.
            for (downstream_id, channel_id) in keepalive_targets {
                if let Some(notify) = self.create_keepalive_job(channel_id, keepalive_interval_secs)
                {
                    self.send_keepalive_to_downstream(downstream_id, notify)
                        .await?;
                }
            }
        }

        Ok(())
    }

    fn create_keepalive_job(
        &self,
        channel_id: ChannelId,
        keepalive_interval_secs: u16,
    ) -> Option<server_to_client::Notify> {
        let last_job = self.get_last_job(channel_id)?;
        let original_job_id = Self::extract_original_job_id(&last_job.notify.job_id)
            .unwrap_or_else(|| last_job.notify.job_id.clone());
        let base_time = last_job.keepalive_base_time;

        // Keep nTime within Bitcoin Core's maximum future-time policy relative to the original
        // upstream job.
        let new_time = last_job
            .notify
            .time
            .0
            .saturating_add(keepalive_interval_secs as u32)
            .min(base_time.saturating_add(MAX_FUTURE_BLOCK_TIME));
        if new_time == last_job.notify.time.0 {
            return None;
        }

        let mut keepalive_notify = last_job.notify;
        keepalive_notify.job_id = self.next_keepalive_job_id(&original_job_id);
        keepalive_notify.time = HexU32Be(new_time);
        // A keepalive only rolls nTime on the current work and must not invalidate prior jobs.
        keepalive_notify.clean_jobs = false;

        let job_channel_id = self.resolve_channel_id(channel_id);
        // Do not recreate job history for a channel that was removed after targets were collected.
        self.channels
            .with_mut(&job_channel_id, |channel| {
                channel.jobs.as_mut().map(|jobs| {
                    jobs.activate(
                        keepalive_notify.job_id.clone(),
                        StoredSv1Job {
                            notify: keepalive_notify.clone(),
                            keepalive_base_time: base_time,
                        },
                        false,
                    )
                })
            })
            .flatten()?;

        Some(keepalive_notify)
    }

    async fn send_keepalive_to_downstream(
        &self,
        downstream_id: DownstreamId,
        notify: server_to_client::Notify,
    ) -> TproxyResult<(), error::Sv1Server> {
        debug!(
            "Sending keepalive job to downstream {} with job_id: {}, time: {}",
            downstream_id, notify.job_id, notify.time.0
        );

        let Some(sender) = self
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&downstream_id)
        else {
            warn!("No sender found for downstream {}", downstream_id);
            return Ok(());
        };
        if sender
            .send(Sv1ServerEvent::Notify(Arc::new(notify)))
            .await
            .is_err()
        {
            warn!(
                "Failed to send keepalive job to downstream {}",
                downstream_id
            );
            return Ok(());
        }

        // The downstream resets this again when it processes the queued notify. Setting it here
        // prevents another server keepalive tick before delivery; both writes only move it ahead.
        if let Err(e) = self.with_registered_downstream(downstream_id, |downstream| {
            downstream
                .downstream_data
                .with(|data| data.keepalive_timer_anchor = Some(Instant::now()))
                .map_err(TproxyError::shutdown)
        }) && !matches!(e.kind, TproxyErrorKind::DownstreamNotPresent(_))
        {
            return Err(e);
        }

        Ok(())
    }

    /// Generates a keepalive job ID by appending a mutation counter to the original job ID.
    /// Format: `{original_job_id}#{counter}` where `#` is the delimiter.
    /// When receiving a share, split on `#` to extract the original job ID.
    fn next_keepalive_job_id(&self, original_job_id: &str) -> String {
        let counter = self
            .keepalive_job_id_counter
            .fetch_add(1, Ordering::Relaxed);
        format!("{original_job_id}#{counter}")
    }

    /// Extracts the original upstream job ID from a keepalive job ID.
    /// Returns None if the job_id doesn't contain the keepalive delimiter.
    fn extract_original_job_id(job_id: &str) -> Option<String> {
        job_id
            .split_once(KEEPALIVE_JOB_ID_DELIMITER)
            .map(|(original, _)| original.to_string())
    }

    /// Returns true if the job_id is a keepalive job (contains the delimiter).
    #[inline]
    fn is_keepalive_job_id(job_id: &str) -> bool {
        job_id.contains(KEEPALIVE_JOB_ID_DELIMITER)
    }

    /// Resolves the storage key for a channel's job history. Aggregated downstreams share the
    /// single broadcast history keyed by `AGGREGATED_CHANNEL_ID`, while non-aggregated channels
    /// store their jobs under their own channel ID.
    fn resolve_channel_id(&self, channel_id: ChannelId) -> ChannelId {
        if self.mode.is_aggregated() {
            AGGREGATED_CHANNEL_ID
        } else {
            channel_id
        }
    }

    /// Gets the last job from the jobs storage.
    /// In aggregated mode, returns the last job from the shared job list.
    /// In non-aggregated mode, returns the last job for the specified channel.
    fn get_last_job(&self, channel_id: ChannelId) -> Option<StoredSv1Job> {
        let channel_id = self.resolve_channel_id(channel_id);

        self.channels
            .with(&channel_id, |channel| {
                channel
                    .jobs
                    .as_ref()
                    .and_then(|jobs| jobs.active().cloned())
            })
            .flatten()
    }

    /// The downstream that owns `channel_id`, if any.
    fn channel_owner(&self, channel_id: ChannelId) -> Option<DownstreamId> {
        self.channels
            .with(&channel_id, |channel| channel.owner)
            .flatten()
    }

    /// Stores a `SetNewPrevHash` in its channel's entry, and returns whether it was stored.
    ///
    /// A downstream's channel is only stored into while its entry exists, which ends when the
    /// channel closes: messages still queued for a closed channel, or for a channel whose
    /// downstream left before it opened, cannot recreate its state. A store and the removal
    /// touch the same entry, so they never interleave. The shared aggregated channel's entry is
    /// created by its first `SetNewPrevHash`.
    fn store_prevhash(&self, prevhash: &SetNewPrevHashOwned) -> bool {
        let store = |channel: &mut ChannelState| channel.prevhash = Some(prevhash.clone());
        if self.mode.is_aggregated() {
            self.channels
                .with_mut_or_default(prevhash.channel_id, store);
            return true;
        }
        self.channels
            .with_mut(&prevhash.channel_id, store)
            .is_some()
    }

    /// Stores a job in its channel's job history, and returns whether it was stored.
    ///
    /// Like [`Self::store_prevhash`], it only stores into an existing entry, so a closed channel's
    /// job history is never recreated.
    fn store_job(
        &self,
        channel_id: ChannelId,
        notify: &server_to_client::Notify,
        resets_job_history: bool,
    ) -> bool {
        self.channels
            .with_mut(&channel_id, |channel| {
                channel
                    .jobs
                    .get_or_insert_with(|| Sv1JobStore::new(self.config.max_past_jobs))
                    .activate(
                        notify.job_id.clone(),
                        StoredSv1Job::upstream(notify.clone()),
                        resets_job_history,
                    );
            })
            .is_some()
    }
}

/// Whether an SV1 answer accepts the request it answers: no error and a result other than
/// `false` (a rejected mining.authorize answers `result: false`).
fn accepts_request(response: &json_rpc::Response) -> bool {
    response.error.is_none() && response.result != serde_json::Value::Bool(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_test_channel_owner(
        server: &Sv1Server,
        channel_id: ChannelId,
        downstream_id: DownstreamId,
    ) {
        server
            .channels
            .with_mut_or_default(channel_id, |channel| channel.owner = Some(downstream_id));
    }

    /// Runs `f` on the job history of `channel_id`, creating it if needed.
    fn with_test_jobs<R>(
        server: &Sv1Server,
        channel_id: ChannelId,
        f: impl FnOnce(&mut Sv1JobStore<StoredSv1Job>) -> R,
    ) -> R {
        server.channels.with_mut_or_default(channel_id, |channel| {
            f(channel.jobs.get_or_insert_with(Default::default))
        })
    }

    /// Reads the job history of `channel_id`, if it has one.
    fn read_test_jobs<R>(
        server: &Sv1Server,
        channel_id: ChannelId,
        f: impl FnOnce(&Sv1JobStore<StoredSv1Job>) -> R,
    ) -> Option<R> {
        server
            .channels
            .with(&channel_id, |channel| channel.jobs.as_ref().map(f))
            .flatten()
    }
    use crate::{
        config::{DownstreamDifficultyConfig, TranslatorConfig, Upstream},
        sv1::downstream::{Sv1JobValidationContext, Sv1SessionState},
    };
    use async_channel::unbounded;
    use std::str::FromStr;
    use stratum_apps::{
        key_utils::Secp256k1PublicKey,
        stratum_core::{
            binary_sv2::{Seq0255Owned, Sv2OptionOwned},
            mining_sv2::{
                ERROR_CODE_OPEN_MINING_CHANNEL_CHANNEL_CAPACITY_EXHAUSTED,
                NewExtendedMiningJobOwned, OpenExtendedMiningChannelSuccessOwned,
                OpenMiningChannelErrorOwned, SetExtranoncePrefixOwned, SetNewPrevHashOwned,
                SetTargetOwned,
            },
            sv1_api::client_to_server,
        },
    };

    fn create_test_config() -> TranslatorConfig {
        let pubkey_str = "9bDuixKmZqAJnrmP746n8zU1wyAQRrus7th9dxnkPg6RzQvCnan";
        let pubkey = Secp256k1PublicKey::from_str(pubkey_str).unwrap();

        let upstream = Upstream::new(
            "127.0.0.1".to_string(),
            4444,
            pubkey,
            "test_user".to_string(),
        );
        let difficulty_config = DownstreamDifficultyConfig::new(100.0, 5.0, true, 60);

        TranslatorConfig::new(
            vec![upstream],
            "0.0.0.0".to_string(), // downstream_address
            3333,                  // downstream_port
            difficulty_config,     // downstream_difficulty_config
            2,                     // max_supported_version
            1,                     // min_supported_version
            4,                     // downstream_extranonce2_size
            false,                 // verify_payout
            true,                  // aggregate_channels
            vec![],                // supported_extensions
            vec![],                // required_extensions
            None,                  // monitoring_address
            None,                  // monitoring_cache_refresh_secs
        )
    }

    fn create_test_sv1_server() -> Sv1Server {
        let (cm_sender, _cm_receiver) = unbounded();
        let (_downstream_sender, cm_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let tproxy_mode = TproxyMode::from(config.aggregate_channels);
        Sv1Server::new(addr, cm_receiver, cm_sender, config, tproxy_mode)
    }

    fn register_test_downstream(
        server: &Sv1Server,
        downstream_id: DownstreamId,
        channel_id: Option<ChannelId>,
        hashrate: Hashrate,
        close_server_channel: bool,
    ) -> Receiver<Sv1ServerEvent> {
        register_test_downstream_with_sv1_receiver(
            server,
            downstream_id,
            channel_id,
            hashrate,
            close_server_channel,
        )
        .0
    }

    fn register_test_downstream_with_sv1_receiver(
        server: &Sv1Server,
        downstream_id: DownstreamId,
        channel_id: Option<ChannelId>,
        hashrate: Hashrate,
        close_server_channel: bool,
    ) -> (Receiver<Sv1ServerEvent>, Receiver<json_rpc::Message>) {
        let (downstream_sv1_sender, downstream_sv1_receiver) = unbounded();
        let (_miner_sender, miner_receiver) = unbounded();
        let (sv1_server_sender, sv1_server_receiver) = unbounded();
        if close_server_channel {
            sv1_server_receiver.close();
        }

        let target = hash_rate_to_target(hashrate as f64, 5.0).unwrap();
        let downstream = Downstream::new(
            downstream_id,
            downstream_sv1_sender,
            miner_receiver,
            server.sv1_server_io.downstream_to_sv1_server_sender.clone(),
            sv1_server_receiver.clone(),
            target,
            Some(hashrate),
            server.config.max_past_jobs,
            #[cfg(feature = "monitoring")]
            "127.0.0.1".parse().unwrap(),
            CancellationToken::new(),
        );
        downstream
            .downstream_data
            .with(|data| data.channel_id = channel_id)
            .unwrap();

        server.downstreams.insert(downstream_id, downstream);
        if let Some(channel_id) = channel_id {
            set_test_channel_owner(server, channel_id, downstream_id);
        }
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .insert(downstream_id, sv1_server_sender);

        (sv1_server_receiver, downstream_sv1_receiver)
    }

    /// Marks a registered test miner as having finished SV1 setup (subscribe and authorize), so
    /// the aggregate counts it once its channel is open.
    fn mark_setup_complete(server: &Sv1Server, downstream_id: DownstreamId) {
        server
            .downstreams
            .with(&downstream_id, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| data.session_state = Sv1SessionState::Ready)
                    .unwrap()
            })
            .unwrap();
    }

    fn message_from_server_event(event: Sv1ServerEvent) -> json_rpc::Message {
        match event {
            Sv1ServerEvent::Notify(notify) => (*notify).clone().into(),
            Sv1ServerEvent::SetDifficulty(difficulty) => difficulty.message,
            Sv1ServerEvent::SetExtranonce { message, .. } => message.into(),
            Sv1ServerEvent::SetupComplete
            | Sv1ServerEvent::HoldKeepalive { .. }
            | Sv1ServerEvent::Hold
            | Sv1ServerEvent::Reattach { .. } => panic!("expected a server notification"),
        }
    }

    fn test_sv1_notify(job_id: &str, clean_jobs: bool) -> server_to_client::Notify {
        let message: json_rpc::Message = serde_json::from_value(serde_json::json!({
            "id": null,
            "method": "mining.notify",
            "params": [
                job_id,
                "00".repeat(32),
                "02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff300344b70e162f5374726174756d2056322053524920506f6f6c2f2f14",
                "feffffff0265adac120000000016001458806074c426bedea9376ac34685eca699f4e90f0000000000000000266a24aa21a9ed50d0d53c0b29a2c630b1c5bd7a133d4758910909abb1a70d37306ed810fa79bc43b70e00",
                [],
                "20000000",
                "1d00ffff",
                "00000001",
                clean_jobs
            ]
        }))
        .unwrap();
        let json_rpc::Message::Notification(notification) = message else {
            unreachable!();
        };
        server_to_client::Notify::try_from(notification).unwrap()
    }

    /// Each downstream is disconnected inside its own slot of the window, so disconnects are
    /// spread across it instead of landing together.
    #[tokio::test(start_paused = true)]
    async fn drain_disconnects_downstreams_one_slot_apart() {
        let server = Arc::new(create_test_sv1_server());
        let ids: Vec<DownstreamId> = (1..=4).collect();
        for &id in &ids {
            register_test_downstream(&server, id, None, 100.0, false);
        }
        let window = Duration::from_secs(40);
        let slot = window / ids.len() as u32;
        let start = tokio::time::Instant::now();
        let drain = tokio::spawn({
            let server = server.clone();
            async move { server.drain_downstreams(window).await }
        });

        let tick = Duration::from_millis(100);
        let mut disconnected_at = vec![None; ids.len()];
        while disconnected_at.iter().any(Option::is_none) {
            assert!(start.elapsed() <= window, "drain overran its window");
            tokio::time::sleep(tick).await;
            for (i, id) in ids.iter().enumerate() {
                let gone = server
                    .downstreams
                    .with(id, |d| d.is_disconnected())
                    .unwrap();
                if gone && disconnected_at[i].is_none() {
                    disconnected_at[i] = Some(start.elapsed());
                }
            }
        }
        for (i, at) in disconnected_at.into_iter().enumerate() {
            let at = at.unwrap();
            let slot_start = slot * i as u32;
            assert!(
                at >= slot_start && at <= slot_start + slot + tick,
                "downstream {} disconnected at {at:?}, outside slot {i}",
                ids[i]
            );
        }

        // Drain returns only once the downstream tasks have removed themselves.
        assert!(!drain.is_finished());
        server.downstreams.clear();
        tokio::time::timeout(Duration::from_secs(1), drain)
            .await
            .expect("drain should finish once downstreams are gone")
            .unwrap();
    }

    /// Miners that leave on their own end the drain early instead of it sleeping out the window.
    #[tokio::test(start_paused = true)]
    async fn drain_ends_once_downstreams_leave_on_their_own() {
        let server = Arc::new(create_test_sv1_server());
        for id in 1..=2 {
            register_test_downstream(&server, id, None, 100.0, false);
        }
        let start = tokio::time::Instant::now();
        let drain = tokio::spawn({
            let server = server.clone();
            async move { server.drain_downstreams(Duration::from_secs(40)).await }
        });

        tokio::time::sleep(Duration::from_millis(1)).await;
        server.downstreams.clear();
        tokio::time::timeout(Duration::from_secs(1), drain)
            .await
            .expect("drain should end once every downstream has left")
            .unwrap();
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    /// The span leaves a tenth of the window, capped at 1s, before the shutdown deadline.
    #[test]
    fn drain_span_ends_before_the_window() {
        assert_eq!(drain_span(Duration::ZERO), Duration::ZERO);
        assert_eq!(
            drain_span(Duration::from_secs(4)),
            Duration::from_millis(3600)
        );
        assert_eq!(drain_span(Duration::from_secs(10)), Duration::from_secs(9));
        assert_eq!(
            drain_span(Duration::from_secs(600)),
            Duration::from_secs(599)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn drain_with_reconnect_sends_client_reconnect_then_closes() {
        let mut server = create_test_sv1_server();
        server.config.drain_send_reconnect = true;
        let (_, miner_rx) =
            register_test_downstream_with_sv1_receiver(&server, 1, None, 100.0, false);
        let server = Arc::new(server);
        let drain = tokio::spawn({
            let server = server.clone();
            async move { server.drain_downstreams(Duration::from_secs(10)).await }
        });

        let json_rpc::Message::Notification(msg) = miner_rx.recv().await.unwrap() else {
            panic!("expected a notification");
        };
        assert_eq!(msg.method, "client.reconnect");
        assert!(
            miner_rx.recv().await.is_err(),
            "outbound channel should close after reconnect"
        );

        server.downstreams.clear();
        drain.await.unwrap();
    }

    #[test]
    fn test_sv1_server_creation() {
        let server = create_test_sv1_server();

        assert_eq!(server.shares_per_minute, 5.0);
        assert_eq!(server.listener_addr.ip().to_string(), "127.0.0.1");
        assert_eq!(server.listener_addr.port(), 3333);
    }

    #[test]
    fn late_share_uses_its_job_validation_context() {
        let server = create_test_sv1_server();
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        let old_job = test_sv1_notify("old", false);
        let mut current_job = test_sv1_notify("current", false);
        current_job.version = HexU32Be(0x20000001);
        with_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| {
            jobs.activate(
                old_job.job_id.clone(),
                StoredSv1Job::upstream(old_job.clone()),
                false,
            );
            jobs.activate(
                current_job.job_id.clone(),
                StoredSv1Job::upstream(current_job.clone()),
                false,
            );
        });

        let old_extranonce: Extranonce = vec![1, 2, 3, 4].try_into().unwrap();
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.job_validation_contexts.activate(
                            old_job.job_id.clone(),
                            Sv1JobValidationContext {
                                extranonce: old_extranonce.clone(),
                                extranonce2_len: 16,
                                // Any valid hash meets this target. The current target below
                                // accepts none, proving submission uses the job's captured target.
                                target: Target::from_le_bytes([0xff; 32]),
                            },
                            false,
                        );
                        data.extranonce1 = vec![9, 9, 9, 9].try_into().unwrap();
                        data.extranonce2_len = 8;
                        data.target = Target::from_le_bytes([0; 32]);
                    })
                    .unwrap();
            })
            .unwrap();

        let submit = client_to_server::Submit {
            user_name: "worker".to_string(),
            job_id: "old".to_string(),
            extra_nonce2: vec![0; 16].try_into().unwrap(),
            time: HexU32Be(1),
            nonce: HexU32Be(0),
            version_bits: None,
            id: 1,
        };

        assert_eq!(
            server.handle_submit(Some(7), &submit).unwrap(),
            client_to_server::SubmitOutcome::Accepted
        );
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        let pending_share = data.pending_share.as_ref().unwrap();
                        assert_eq!(
                            pending_share.extranonce,
                            Vec::<u8>::from(old_extranonce.clone())
                        );
                        assert_eq!(pending_share.extranonce2_len, 16);
                        assert_eq!(pending_share.job_version, Some(old_job.version.0));
                        assert_ne!(pending_share.job_version, Some(current_job.version.0));
                    })
                    .unwrap();
            })
            .unwrap();
    }

    #[test]
    fn duplicate_sv1_share_is_rejected_before_forwarding() {
        let server = create_test_sv1_server();
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        let job = test_sv1_notify("job", false);
        with_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| {
            jobs.activate(
                job.job_id.clone(),
                StoredSv1Job::upstream(job.clone()),
                false,
            );
        });
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.job_validation_contexts.activate(
                            job.job_id.clone(),
                            Sv1JobValidationContext {
                                extranonce: vec![1, 2, 3, 4].try_into().unwrap(),
                                extranonce2_len: 16,
                                target: Target::from_le_bytes([0xff; 32]),
                            },
                            false,
                        );
                    })
                    .unwrap();
            })
            .unwrap();
        let submit = client_to_server::Submit {
            user_name: "worker".to_string(),
            job_id: job.job_id,
            extra_nonce2: vec![0; 16].try_into().unwrap(),
            time: HexU32Be(1),
            nonce: HexU32Be(0),
            version_bits: None,
            id: 1,
        };

        assert_eq!(
            server.handle_submit(Some(7), &submit).unwrap(),
            client_to_server::SubmitOutcome::Accepted
        );
        assert_eq!(
            server.handle_submit(Some(7), &submit).unwrap(),
            client_to_server::SubmitOutcome::Rejected(
                client_to_server::SubmitError::DuplicateShare
            )
        );
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| assert_eq!(data.accepted_share_hashes.len(), 1))
                    .unwrap();
            })
            .unwrap();
    }

    #[test]
    fn sv1_share_rejections_distinguish_missing_jobs_and_low_difficulty() {
        let server = create_test_sv1_server();
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        let mut submit = client_to_server::Submit {
            user_name: "worker".to_string(),
            job_id: "missing".to_string(),
            extra_nonce2: vec![0; 16].try_into().unwrap(),
            time: HexU32Be(1),
            nonce: HexU32Be(0),
            version_bits: None,
            id: 1,
        };

        assert_eq!(
            server.handle_submit(Some(7), &submit).unwrap(),
            client_to_server::SubmitOutcome::Rejected(client_to_server::SubmitError::JobNotFound)
        );

        let job = test_sv1_notify("job", false);
        with_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| {
            jobs.activate(
                job.job_id.clone(),
                StoredSv1Job::upstream(job.clone()),
                false,
            );
        });
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.job_validation_contexts.activate(
                            job.job_id.clone(),
                            Sv1JobValidationContext {
                                extranonce: vec![1, 2, 3, 4].try_into().unwrap(),
                                extranonce2_len: 16,
                                // No hash can meet the zero target.
                                target: Target::from_le_bytes([0; 32]),
                            },
                            false,
                        );
                    })
                    .unwrap();
            })
            .unwrap();
        submit.job_id = job.job_id;

        assert_eq!(
            server.handle_submit(Some(7), &submit).unwrap(),
            client_to_server::SubmitOutcome::Rejected(
                client_to_server::SubmitError::LowDifficultyShare
            )
        );
    }

    #[tokio::test]
    async fn authorize_before_subscribe_does_not_enable_mining_notifications_early() {
        let server = create_test_sv1_server();
        let (downstream_sv1_sender, downstream_sv1_receiver) = unbounded();
        let (_miner_sender, miner_receiver) = unbounded();
        let (sv1_server_sender, sv1_server_receiver) = unbounded();
        let downstream_id = 7;
        let target = hash_rate_to_target(100.0, 5.0).unwrap();
        let downstream = Downstream::new(
            downstream_id,
            downstream_sv1_sender,
            miner_receiver,
            server.sv1_server_io.downstream_to_sv1_server_sender.clone(),
            sv1_server_receiver.clone(),
            target,
            Some(100.0),
            server.config.max_past_jobs,
            #[cfg(feature = "monitoring")]
            "127.0.0.1".parse().unwrap(),
            CancellationToken::new(),
        );
        downstream
            .downstream_data
            .with(|data| data.channel_id = Some(9))
            .unwrap();
        server.downstreams.insert(downstream_id, downstream);
        set_test_channel_owner(&server, 9, downstream_id);
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .insert(downstream_id, sv1_server_sender);

        let cached_set_difficulty: json_rpc::Message =
            serde_json::from_str(r#"{"id":null,"method":"mining.set_difficulty","params":[1.0]}"#)
                .unwrap();
        let cached_notify: json_rpc::Message = serde_json::from_str(
            r#"{"id":null,"method":"mining.notify","params":["job","0000000000000000000000000000000000000000000000000000000000000000","","",[],"20000000","1d00ffff","5f5e1000",true]}"#,
        )
        .unwrap();
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.cached_set_difficulty = Some(Sv1Difficulty {
                            message: cached_set_difficulty,
                            target: data.target,
                        });
                        let Sv1ServerEvent::Notify(notify) = Sv1ServerEvent::from(cached_notify)
                        else {
                            panic!("expected notify fixture");
                        };
                        data.cached_notify = Some(notify);
                    })
                    .unwrap();
            })
            .unwrap();

        let authorize: json_rpc::Message = serde_json::from_str(
            r#"{"id":1,"method":"mining.authorize","params":["user.worker","x"]}"#,
        )
        .unwrap();
        server
            .process_sv1_message(7, authorize.try_into().unwrap())
            .await
            .unwrap();

        assert!(matches!(
            downstream_sv1_receiver.recv().await.unwrap(),
            json_rpc::Message::OkResponse(_)
        ));
        assert!(downstream_sv1_receiver.try_recv().is_err());
        assert_eq!(
            server.downstreams.with(&7, |downstream| downstream
                .downstream_data
                .with(|data| data.session_state)
                .unwrap()),
            Some(Sv1SessionState::Starting {
                subscribed: false,
                authorized: true,
            })
        );

        let subscribe: json_rpc::Message =
            serde_json::from_str(r#"{"id":2,"method":"mining.subscribe","params":[]}"#).unwrap();
        server
            .process_sv1_message(7, subscribe.try_into().unwrap())
            .await
            .unwrap();
        server
            .downstreams
            .get_cloned(&7)
            .unwrap()
            .handle_sv1_server_message()
            .await
            .unwrap();

        assert!(matches!(
            downstream_sv1_receiver.recv().await.unwrap(),
            json_rpc::Message::OkResponse(_)
        ));
        assert!(matches!(
            downstream_sv1_receiver.recv().await.unwrap(),
            json_rpc::Message::Notification(notification)
                if notification.method == "mining.set_difficulty"
        ));
        assert!(matches!(
            downstream_sv1_receiver.recv().await.unwrap(),
            json_rpc::Message::Notification(notification)
                if notification.method == "mining.notify"
        ));
        assert_eq!(
            server.downstreams.with(&7, |downstream| downstream
                .downstream_data
                .with(|data| data.session_state)
                .unwrap()),
            Some(Sv1SessionState::Ready)
        );
    }

    #[tokio::test]
    async fn queued_presubscribe_prefix_is_included_in_the_response() {
        let server = create_test_sv1_server();
        let (downstream_sv1_sender, downstream_sv1_receiver) = unbounded();
        let (_miner_sender, miner_receiver) = unbounded();
        let (sv1_server_sender, sv1_server_receiver) = unbounded();
        let downstream_id = 7;
        let target = hash_rate_to_target(100.0, 5.0).unwrap();
        let downstream = Downstream::new(
            downstream_id,
            downstream_sv1_sender,
            miner_receiver,
            server.sv1_server_io.downstream_to_sv1_server_sender.clone(),
            sv1_server_receiver,
            target,
            Some(100.0),
            server.config.max_past_jobs,
            #[cfg(feature = "monitoring")]
            "127.0.0.1".parse().unwrap(),
            CancellationToken::new(),
        );
        downstream
            .downstream_data
            .with(|data| {
                data.channel_id = Some(42);
                data.supports_set_extranonce = true;
            })
            .unwrap();
        server.downstreams.insert(downstream_id, downstream.clone());
        set_test_channel_owner(&server, 42, downstream_id);
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .insert(downstream_id, sv1_server_sender);

        let authorize: json_rpc::Message = serde_json::from_str(
            r#"{"id":1,"method":"mining.authorize","params":["user.worker","x"]}"#,
        )
        .unwrap();
        server
            .process_sv1_message(7, authorize.try_into().unwrap())
            .await
            .unwrap();
        assert!(matches!(
            downstream_sv1_receiver.recv().await.unwrap(),
            json_rpc::Message::OkResponse(_)
        ));

        let new_extranonce_bytes = vec![1, 2, 3, 4];
        let new_extranonce: Extranonce = new_extranonce_bytes.clone().try_into().unwrap();
        server
            .handle_upstream_extranonce_change(SetExtranoncePrefixOwned {
                channel_id: 42,
                extranonce_prefix: new_extranonce_bytes.try_into().unwrap(),
            })
            .await
            .unwrap();

        // Process subscribe before the downstream task consumes the queued prefix change. The
        // server has already applied this prefix, so the response needs no follow-up notification.
        let subscribe: json_rpc::Message =
            serde_json::from_str(r#"{"id":2,"method":"mining.subscribe","params":[]}"#).unwrap();
        server
            .process_sv1_message(7, subscribe.try_into().unwrap())
            .await
            .unwrap();
        let json_rpc::Message::OkResponse(response) = downstream_sv1_receiver.recv().await.unwrap()
        else {
            panic!("expected subscribe response");
        };
        let subscribe_response = server_to_client::Subscribe::try_from(&response).unwrap();
        assert_eq!(subscribe_response.extra_nonce1, new_extranonce);

        downstream.handle_sv1_server_message().await.unwrap();
        assert!(downstream_sv1_receiver.try_recv().is_err());

        downstream.handle_sv1_server_message().await.unwrap();
        assert_eq!(
            downstream
                .downstream_data
                .with(|data| data.session_state)
                .unwrap(),
            Sv1SessionState::Ready
        );
    }

    #[tokio::test]
    async fn queued_prefix_cannot_change_an_in_flight_subscribe_response() {
        let server = create_test_sv1_server();
        // Backpressure is only a test scheduling barrier: pause the real response path
        // after it has captured extranonce1 but before record_response runs.
        let (wire_sender, wire_receiver) = async_channel::bounded(1);
        let (_miner_sender, miner_receiver) = unbounded();
        let (event_sender, event_receiver) = unbounded();
        let downstream = Downstream::new(
            7,
            wire_sender.clone(),
            miner_receiver,
            server.sv1_server_io.downstream_to_sv1_server_sender.clone(),
            event_receiver,
            hash_rate_to_target(100.0, 5.0).unwrap(),
            Some(100.0),
            server.config.max_past_jobs,
            #[cfg(feature = "monitoring")]
            "127.0.0.1".parse().unwrap(),
            CancellationToken::new(),
        );
        downstream
            .downstream_data
            .with(|data| {
                data.channel_id = Some(42);
                data.extranonce1 = vec![1, 2, 3, 4].try_into().unwrap();
                data.supports_set_extranonce = true;
            })
            .unwrap();
        server.downstreams.insert(7, downstream.clone());
        set_test_channel_owner(&server, 42, 7);
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .insert(7, event_sender);

        wire_sender
            .send(serde_json::from_str(r#"{"id":99,"result":true,"error":null}"#).unwrap())
            .await
            .unwrap();
        let new_extranonce: Extranonce = vec![9; 4].try_into().unwrap();
        server
            .handle_upstream_extranonce_change(SetExtranoncePrefixOwned {
                channel_id: 42,
                extranonce_prefix: vec![8; 4].try_into().unwrap(),
            })
            .await
            .unwrap();
        server
            .handle_upstream_extranonce_change(SetExtranoncePrefixOwned {
                channel_id: 42,
                extranonce_prefix: vec![9; 4].try_into().unwrap(),
            })
            .await
            .unwrap();
        let subscribe: json_rpc::Message =
            serde_json::from_str(r#"{"id":2,"method":"mining.subscribe","params":[]}"#).unwrap();
        let mut response = Box::pin(server.process_sv1_message(7, subscribe.try_into().unwrap()));
        let pending = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(response.as_mut(), cx).is_pending())
        })
        .await;
        assert!(pending);

        downstream.handle_sv1_server_message().await.unwrap();
        assert_eq!(
            downstream
                .downstream_data
                .with(|data| data.extranonce1.clone())
                .unwrap(),
            new_extranonce
        );
        wire_receiver.recv().await.unwrap();
        response.await.unwrap();
        let json_rpc::Message::OkResponse(response) = wire_receiver.recv().await.unwrap() else {
            panic!("expected subscribe response");
        };
        assert!(
            wire_receiver.is_empty(),
            "no correcting set_extranonce was sent"
        );
        assert_eq!(
            downstream
                .downstream_data
                .with(|data| data.extranonce1.clone())
                .unwrap(),
            new_extranonce
        );
        let subscribe_response = server_to_client::Subscribe::try_from(&response).unwrap();
        downstream.handle_sv1_server_message().await.unwrap();
        assert!(wire_receiver.try_recv().is_err());
        assert_eq!(
            subscribe_response.extra_nonce1, new_extranonce,
            "a silently applied prefix must also be advertised in subscribe"
        );
    }

    #[tokio::test]
    async fn prefix_support_is_required_at_job_delivery_not_during_setup() {
        for mode in [TproxyMode::Aggregated, TproxyMode::NonAggregated] {
            for ready_before_change in [false, true] {
                for announce_support in [false, true] {
                    let mut server = create_test_sv1_server();
                    server.mode = mode;
                    let (_, wire) = register_test_downstream_with_sv1_receiver(
                        &server,
                        7,
                        Some(42),
                        100.0,
                        false,
                    );
                    let downstream = server.downstreams.get_cloned(&7).unwrap();
                    let request = |id, method, params| {
                        let message: json_rpc::Message =
                            serde_json::from_value(serde_json::json!({
                                "id": id, "method": method, "params": params,
                            }))
                            .unwrap();
                        Client2Server::try_from(message).unwrap()
                    };
                    server
                        .process_sv1_message(
                            7,
                            request(1, "mining.subscribe", serde_json::json!([])),
                        )
                        .await
                        .unwrap();
                    assert!(matches!(
                        wire.try_recv().unwrap(),
                        json_rpc::Message::OkResponse(_)
                    ));
                    if ready_before_change {
                        server
                            .process_sv1_message(
                                7,
                                request(
                                    2,
                                    "mining.authorize",
                                    serde_json::json!(["user.worker", "x"]),
                                ),
                            )
                            .await
                            .unwrap();
                        wire.try_recv().unwrap();
                        downstream.handle_sv1_server_message().await.unwrap();
                    }
                    server
                        .handle_upstream_extranonce_change(SetExtranoncePrefixOwned {
                            channel_id: 42,
                            extranonce_prefix: vec![9; 4].try_into().unwrap(),
                        })
                        .await
                        .unwrap();
                    downstream.handle_sv1_server_message().await.unwrap();
                    assert!(!downstream.is_disconnected());
                    assert!(wire.try_recv().is_err());
                    let notify: json_rpc::Message = serde_json::from_value(serde_json::json!({
                        "id": null, "method": "mining.notify",
                        "params": ["new", "00".repeat(32), "", "", [], "20000000",
                            "1d00ffff", "5f5e1000", true],
                    }))
                    .unwrap();
                    let sender = server
                        .sv1_server_io
                        .sv1_server_to_downstream_sender
                        .get_cloned(&7)
                        .unwrap();
                    if !ready_before_change {
                        sender
                            .send(Sv1ServerEvent::from(notify.clone()))
                            .await
                            .unwrap();
                        downstream.handle_sv1_server_message().await.unwrap();
                        assert!(!downstream.is_disconnected());
                    }
                    // This announcement is deliberately after the prefix event, and in the
                    // ready case also after authorize. It must still be honored before delivery.
                    if announce_support {
                        server
                            .process_sv1_message(
                                7,
                                request(3, "mining.extranonce.subscribe", serde_json::json!([])),
                            )
                            .await
                            .unwrap();
                        let json_rpc::Message::OkResponse(response) = wire.try_recv().unwrap()
                        else {
                            panic!("expected capability acknowledgement");
                        };
                        assert_eq!(response.result, serde_json::json!(true));
                    }
                    if ready_before_change {
                        sender
                            .send(Sv1ServerEvent::from(notify.clone()))
                            .await
                            .unwrap();
                    } else {
                        server
                            .process_sv1_message(
                                7,
                                request(
                                    2,
                                    "mining.authorize",
                                    serde_json::json!(["user.worker", "x"]),
                                ),
                            )
                            .await
                            .unwrap();
                        wire.try_recv().unwrap();
                    }
                    downstream.handle_sv1_server_message().await.unwrap();
                    assert_eq!(downstream.was_asked_to_reconnect(), !announce_support);
                    if announce_support {
                        let json_rpc::Message::Notification(update) = wire.try_recv().unwrap()
                        else {
                            panic!("expected prefix update before notify");
                        };
                        let update = server_to_client::SetExtranonce::try_from(update).unwrap();
                        assert_eq!(update.extra_nonce1, vec![9; 4].try_into().unwrap());
                        assert_eq!(
                            serde_json::to_value(wire.try_recv().unwrap()).unwrap(),
                            serde_json::to_value(&notify).unwrap()
                        );
                        assert_eq!(
                            downstream
                                .downstream_data
                                .with(|data| data.job_validation_context("new").unwrap().extranonce)
                                .unwrap(),
                            update.extra_nonce1
                        );
                    } else {
                        let json_rpc::Message::Notification(reconnect) = wire.try_recv().unwrap()
                        else {
                            panic!("expected client.reconnect");
                        };
                        assert_eq!(reconnect.method, "client.reconnect");
                        assert!(
                            downstream
                                .downstream_data
                                .with(|data| data.job_validation_context("new").is_none())
                                .unwrap()
                        );
                    }
                    assert!(wire.try_recv().is_err());
                }
            }
        }
    }

    #[tokio::test]
    async fn extranonce_subscribe_records_downstream_support() {
        let server = create_test_sv1_server();
        let (_, downstream_sv1_receiver) =
            register_test_downstream_with_sv1_receiver(&server, 7, Some(9), 100.0, false);
        let subscribe: json_rpc::Message =
            serde_json::from_str(r#"{"id":1,"method":"mining.extranonce.subscribe","params":[]}"#)
                .unwrap();

        server
            .process_sv1_message(7, subscribe.try_into().unwrap())
            .await
            .unwrap();

        let json_rpc::Message::OkResponse(response) = downstream_sv1_receiver.recv().await.unwrap()
        else {
            panic!("expected mining.extranonce.subscribe response");
        };
        assert_eq!(response.id, 1);
        assert_eq!(response.result, serde_json::json!(true));

        assert_eq!(
            server.downstreams.with(&7, |downstream| downstream
                .downstream_data
                .with(|data| data.supports_set_extranonce)
                .unwrap()),
            Some(true)
        );
    }

    #[test]
    fn test_sv1_server_config() {
        let mut config = create_test_config();
        config.downstream_difficulty_config.enable_vardiff = true;

        let (cm_sender, _cm_receiver) = unbounded();
        let (_downstream_sender, cm_receiver) = unbounded();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let tproxy_mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(addr, cm_receiver, cm_sender, config, tproxy_mode);

        assert!(server.config.downstream_difficulty_config.enable_vardiff);
    }

    #[tokio::test]
    async fn missing_downstream_requests_disconnect() {
        let server = create_test_sv1_server();

        let error = server.handle_open_channel_request(7).await.unwrap_err();

        assert!(matches!(error.action, Action::Disconnect(7)));
    }

    #[tokio::test]
    async fn pre_channel_sv1_message_queue_disconnects_at_limit() {
        let (server_to_channel_manager_sender, _server_to_channel_manager_receiver) = unbounded();
        let (_channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        server.set_user_identity("test_user".to_string());
        let downstream_id = 7;
        let _downstream_receiver =
            register_test_downstream(&server, downstream_id, None, 100.0, false);
        let message = json_rpc::Message::StandardRequest(json_rpc::StandardRequest {
            id: 1,
            method: "mining.subscribe".to_string(),
            params: serde_json::json!([]),
        });

        for _ in 0..MAX_QUEUED_SV1_HANDSHAKE_MESSAGES {
            server
                .sv1_server_io
                .downstream_to_sv1_server_sender
                .send((downstream_id, message.clone()))
                .await
                .unwrap();
            server.handle_downstream_message().await.unwrap();
        }

        server
            .sv1_server_io
            .downstream_to_sv1_server_sender
            .send((downstream_id, message))
            .await
            .unwrap();
        let error = server.handle_downstream_message().await.unwrap_err();

        assert!(matches!(error.action, Action::Disconnect(7)));
        assert!(matches!(
            error.kind,
            TproxyErrorKind::Sv1HandshakeMessageQueueFull
        ));
        assert_eq!(
            server
                .with_registered_downstream(downstream_id, |downstream| {
                    downstream
                        .downstream_data
                        .with(|data| data.queued_sv1_handshake_messages.len())
                        .map_err(TproxyError::shutdown)
                })
                .unwrap(),
            MAX_QUEUED_SV1_HANDSHAKE_MESSAGES
        );

        let cancellation_token = CancellationToken::new();
        assert_eq!(
            server
                .handle_error_action(
                    "pre_channel_sv1_message_queue_disconnects_at_limit",
                    &error,
                    &cancellation_token,
                )
                .await,
            LoopControl::Continue
        );
        assert!(!server.downstreams.contains_key(&downstream_id));
    }

    #[tokio::test]
    async fn downstream_removed_before_open_forwarding_clears_pending_request() {
        let server = create_test_sv1_server();
        server.request_id_to_downstream_id.insert(42, 7);

        let error = server
            .forward_pending_open_channel_request(42, 7)
            .await
            .unwrap_err();

        assert!(matches!(error.action, Action::Disconnect(7)));
        assert!(matches!(
            error.kind,
            TproxyErrorKind::DownstreamNotPresent(7)
        ));
        assert!(server.request_id_to_downstream_id.is_empty());
    }

    #[tokio::test]
    async fn rejected_open_request_disconnects_pending_downstream() {
        let (server_to_channel_manager_sender, _server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 7, None, 100.0, false);
        server.request_id_to_downstream_id.insert(42, 7);
        channel_manager_to_server_sender
            .send(MiningOwned::OpenMiningChannelError(
                OpenMiningChannelErrorOwned {
                    request_id: 42,
                    error_code: ERROR_CODE_OPEN_MINING_CHANNEL_CHANNEL_CAPACITY_EXHAUSTED
                        .try_into()
                        .unwrap(),
                },
            ))
            .await
            .unwrap();

        let error = server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap_err();
        assert!(matches!(error.action, Action::Disconnect(7)));
        assert!(server.request_id_to_downstream_id.is_empty());

        let cancellation_token = CancellationToken::new();
        let control = server
            .handle_error_action("rejected open request", &error, &cancellation_token)
            .await;
        assert!(matches!(control, LoopControl::Continue));
        assert!(!server.downstreams.contains_key(&7));
        assert!(
            !server
                .sv1_server_io
                .sv1_server_to_downstream_sender
                .contains_key(&7)
        );
    }

    #[tokio::test]
    async fn upstream_close_cancels_the_corresponding_sv1_connection() {
        let (server_to_channel_manager_sender, server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 7, Some(42), 100.0, false);
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        channel_manager_to_server_sender
            .send(MiningOwned::CloseChannel(CloseChannelOwned {
                channel_id: 42,
                reason_code: Str0255Owned::try_from("upstream closed channel".to_string()).unwrap(),
            }))
            .await
            .unwrap();

        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();

        assert!(downstream.is_disconnected());
        assert!(server.channel_owner(42).is_none());
        assert_eq!(
            downstream
                .downstream_data
                .with(|data| data.channel_id)
                .unwrap(),
            None
        );
        assert!(server_to_channel_manager_receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn unsupported_prefix_change_waits_for_job_then_keeps_channel_for_cleanup() {
        let (server_to_channel_manager_sender, server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 7, Some(42), 100.0, false);
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        downstream
            .downstream_data
            .with(|data| {
                data.session_state = Sv1SessionState::Starting {
                    subscribed: true,
                    authorized: false,
                };
            })
            .unwrap();
        channel_manager_to_server_sender
            .send(MiningOwned::SetExtranoncePrefix(SetExtranoncePrefixOwned {
                channel_id: 42,
                extranonce_prefix: vec![1, 2, 3, 4].try_into().unwrap(),
            }))
            .await
            .unwrap();

        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();

        assert!(!downstream.is_disconnected());
        downstream.handle_sv1_server_message().await.unwrap();
        assert!(!downstream.is_disconnected());
        let notify = serde_json::from_str::<json_rpc::Message>(
            r#"{"id":null,"method":"mining.notify","params":["new","0000000000000000000000000000000000000000000000000000000000000000","","",[],"20000000","1d00ffff","5f5e1000",true]}"#,
        ).unwrap();
        let sender = server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&7)
            .unwrap();
        sender.send(Sv1ServerEvent::from(notify)).await.unwrap();
        downstream.handle_sv1_server_message().await.unwrap();
        assert!(!downstream.is_disconnected());
        downstream
            .downstream_data
            .with(|data| {
                data.session_state
                    .record_response(Sv1SetupRequest::Authorize);
            })
            .unwrap();
        sender.send(Sv1ServerEvent::SetupComplete).await.unwrap();
        downstream.handle_sv1_server_message().await.unwrap();
        assert!(downstream.was_asked_to_reconnect());
        assert_eq!(server.channel_owner(42), Some(7));
        assert_eq!(
            downstream
                .downstream_data
                .with(|data| data.channel_id)
                .unwrap(),
            Some(42)
        );
        assert!(server_to_channel_manager_receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn extranonce_prefix_change_notifies_supported_miner_without_disconnect() {
        let (server_to_channel_manager_sender, _server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        let downstream_receiver = register_test_downstream(&server, 7, Some(42), 100.0, false);
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        downstream
            .downstream_data
            .with(|data| {
                data.supports_set_extranonce = true;
                data.session_state = Sv1SessionState::Ready;
            })
            .unwrap();
        channel_manager_to_server_sender
            .send(MiningOwned::SetExtranoncePrefix(SetExtranoncePrefixOwned {
                channel_id: 42,
                extranonce_prefix: vec![1, 2, 3, 4].try_into().unwrap(),
            }))
            .await
            .unwrap();

        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();

        assert!(!downstream.is_disconnected());
        assert!(matches!(
            downstream_receiver.recv().await.unwrap(),
            Sv1ServerEvent::SetExtranonce {
                notify_miner: true,
                ..
            }
        ));
        downstream
            .downstream_data
            .with(|data| {
                assert_eq!(data.pending_set_extranonce_notifications, 1);
                assert!(data.keepalive_timer_anchor.is_none());
            })
            .unwrap();
    }

    #[tokio::test]
    async fn late_open_success_closes_channel_for_disconnected_downstream() {
        let (server_to_channel_manager_sender, server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        let target = hash_rate_to_target(200.0, 5.0).unwrap();
        server.request_id_to_downstream_id.insert(42, 7);
        channel_manager_to_server_sender
            .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                OpenExtendedMiningChannelSuccessOwned {
                    request_id: 42,
                    channel_id: 9,
                    target: target.to_le_bytes().into(),
                    extranonce_size: 4,
                    extranonce_prefix: vec![0; 4].try_into().unwrap(),
                    group_channel_id: 0,
                },
            ))
            .await
            .unwrap();

        server.handle_upstream_message(target).await.unwrap();

        let (message, _) = server_to_channel_manager_receiver
            .try_recv()
            .expect("the orphaned channel should be closed");
        assert!(matches!(message, MiningOwned::CloseChannel(close) if close.channel_id == 9));
        assert!(server.request_id_to_downstream_id.is_empty());
    }

    #[tokio::test]
    async fn aggregated_state_change_ignores_unopened_downstreams() {
        let (channel_manager_sender, channel_manager_receiver) = unbounded();
        let (_upstream_sender, upstream_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            upstream_receiver,
            channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 1, Some(1), 100.0, false);
        mark_setup_complete(&server, 1);
        register_test_downstream(&server, 2, None, 100.0, false);
        mark_setup_complete(&server, 2);

        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();

        let (message, _) = channel_manager_receiver.recv().await.unwrap();
        let MiningOwned::UpdateChannel(update) = message else {
            panic!("expected UpdateChannel");
        };
        assert_eq!(update.nominal_hash_rate, 100.0);
    }

    #[tokio::test]
    async fn unchanged_aggregated_update_channel_is_sent_once() {
        let (channel_manager_sender, channel_manager_receiver) = unbounded();
        let (_upstream_sender, upstream_receiver) = unbounded();
        let config = create_test_config();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            "127.0.0.1:3333".parse().unwrap(),
            upstream_receiver,
            channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 1, Some(1), 100.0, false);
        mark_setup_complete(&server, 1);

        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();
        assert!(channel_manager_receiver.try_recv().is_ok());

        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();
        assert!(
            channel_manager_receiver.try_recv().is_err(),
            "the same aggregate must not be sent again"
        );
    }

    /// Sends `wire` from miner 7, answers its channel open if one was requested, and returns how
    /// many aggregate `UpdateChannel`s reached the channel manager meanwhile.
    async fn aggregate_updates_for(
        server: &Sv1Server,
        to_server: &Sender<MiningOwned>,
        from_server: &Receiver<(MiningOwned, Option<ShareOrigin>)>,
        wires: &[&str],
    ) -> usize {
        let mut updates = 0;
        let target = hash_rate_to_target(100.0, 5.0).unwrap();
        for wire in wires {
            receive_request(server, serde_json::from_str(wire).unwrap())
                .await
                .unwrap();
            while let Ok((message, _)) = from_server.try_recv() {
                match message {
                    MiningOwned::OpenExtendedMiningChannel(open) => {
                        to_server
                            .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                                OpenExtendedMiningChannelSuccessOwned {
                                    request_id: open.request_id,
                                    channel_id: 9,
                                    target: target.to_le_bytes().into(),
                                    extranonce_size: 4,
                                    extranonce_prefix: vec![1, 2, 3, 4].try_into().unwrap(),
                                    group_channel_id: 0,
                                },
                            ))
                            .await
                            .unwrap();
                        server.handle_upstream_message(target).await.unwrap();
                    }
                    MiningOwned::UpdateChannel(_) => updates += 1,
                    _ => {}
                }
            }
        }
        while let Ok((message, _)) = from_server.try_recv() {
            if matches!(message, MiningOwned::UpdateChannel(_)) {
                updates += 1;
            }
        }
        updates
    }

    fn count_updates(from_server: &Receiver<(MiningOwned, Option<ShareOrigin>)>) -> usize {
        std::iter::from_fn(|| from_server.try_recv().ok())
            .filter(|(message, _)| matches!(message, MiningOwned::UpdateChannel(_)))
            .count()
    }

    const CONFIGURE: &str = r#"{"id":1,"method":"mining.configure","params":[["version-rolling"],{"version-rolling.mask":"1fffe000","version-rolling.min-bit-count":2}]}"#;
    const SUBSCRIBE: &str = r#"{"id":2,"method":"mining.subscribe","params":["miner/1.0"]}"#;
    const AUTHORIZE: &str = r#"{"id":3,"method":"mining.authorize","params":["worker",""]}"#;

    // A miner that only sends mining.configure opens a channel but never finishes setup, so its
    // connect and disconnect leave the aggregate unchanged and send nothing upstream.
    #[tokio::test]
    async fn a_configure_only_connect_and_disconnect_sends_no_aggregate_update() {
        let (server, to_server, from_server) = vardiff_server(true);
        let (_events, _responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);

        let mut updates =
            aggregate_updates_for(&server, &to_server, &from_server, &[CONFIGURE]).await;
        server.handle_downstream_disconnect(7).await.unwrap();
        updates += count_updates(&from_server);

        assert_eq!(updates, 0);
    }

    #[tokio::test]
    async fn a_subscribe_only_client_sends_no_aggregate_update() {
        let (server, to_server, from_server) = vardiff_server(true);
        let (_events, _responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);

        let mut updates =
            aggregate_updates_for(&server, &to_server, &from_server, &[CONFIGURE, SUBSCRIBE]).await;
        server.handle_downstream_disconnect(7).await.unwrap();
        updates += count_updates(&from_server);

        assert_eq!(updates, 0);
    }

    // A miner joins the aggregate exactly once, when subscribe and authorize have both been
    // answered (in either order), and leaving it is one more update.
    #[tokio::test]
    async fn a_miner_joins_the_aggregate_once_its_setup_completes_in_either_order() {
        for sequence in [
            [CONFIGURE, SUBSCRIBE, AUTHORIZE],
            [CONFIGURE, AUTHORIZE, SUBSCRIBE],
        ] {
            let (server, to_server, from_server) = vardiff_server(true);
            let (_events, _responses) =
                register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);

            let joined = aggregate_updates_for(&server, &to_server, &from_server, &sequence).await;
            assert_eq!(joined, 1, "one update when setup completes ({sequence:?})");

            server.handle_downstream_disconnect(7).await.unwrap();
            assert_eq!(count_updates(&from_server), 1, "one update when it leaves");
        }
    }

    // Non-aggregated mode has no aggregate: the gate changes nothing there.
    /// The vardiff tick's aggregate leaves out a miner whose channel is open but whose setup is
    /// not complete, as connect and disconnect do.
    #[tokio::test]
    async fn the_vardiff_tick_leaves_an_open_but_incomplete_miner_out_of_the_aggregate() {
        let (server, _to_server, from_server) = vardiff_server(true);
        let _complete = register_test_downstream(&server, 7, Some(9), 100.0, false);
        mark_setup_complete(&server, 7);
        let _incomplete = register_test_downstream(&server, 8, Some(10), 100.0, false);
        // Both estimates change on this tick.
        set_test_vardiff_shares(&server, 7, 1_000);
        set_test_vardiff_shares(&server, 8, 1_000);

        server.handle_vardiff_updates().await.unwrap();

        let Ok((MiningOwned::UpdateChannel(update), _)) = from_server.try_recv() else {
            panic!("expected the aggregate update");
        };
        let complete_hashrate = read_test_data(&server, 7, |data| data.hashrate.unwrap());
        assert!(complete_hashrate > 100.0, "7's estimate changed");
        assert_eq!(
            update.nominal_hash_rate, complete_hashrate,
            "only the miner that finished setup is counted"
        );
        assert!(from_server.is_empty());
    }

    /// Only an accepted subscribe or authorize advances setup: a rejected mining.authorize
    /// (`result: false`) never makes a miner count in the aggregate. This translator accepts every
    /// authorize today, so the rejection is built directly.
    #[test]
    fn a_rejected_authorize_does_not_advance_setup() {
        let authorize = client_to_server::Authorize {
            id: 3,
            name: "worker".to_string(),
            password: String::new(),
        };
        assert!(accepts_request(&authorize.clone().respond(true)));
        assert!(!accepts_request(&authorize.respond(false)));
    }

    #[tokio::test]
    async fn non_aggregated_setup_and_disconnect_send_no_aggregate_update() {
        let (server, to_server, from_server) = vardiff_server(false);
        let (_events, _responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);

        let mut updates = aggregate_updates_for(
            &server,
            &to_server,
            &from_server,
            &[CONFIGURE, SUBSCRIBE, AUTHORIZE],
        )
        .await;
        server.handle_downstream_disconnect(7).await.unwrap();
        updates += count_updates(&from_server);

        assert_eq!(updates, 0);
    }

    #[tokio::test]
    async fn a_changed_aggregate_is_sent_again() {
        let (channel_manager_sender, channel_manager_receiver) = unbounded();
        let (_upstream_sender, upstream_receiver) = unbounded();
        let config = create_test_config();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            "127.0.0.1:3333".parse().unwrap(),
            upstream_receiver,
            channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 1, Some(1), 100.0, false);
        mark_setup_complete(&server, 1);
        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();
        assert!(channel_manager_receiver.try_recv().is_ok());

        register_test_downstream(&server, 2, Some(2), 200.0, false);
        mark_setup_complete(&server, 2);
        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();
        let (message, _) = channel_manager_receiver.try_recv().unwrap();
        let MiningOwned::UpdateChannel(update) = message else {
            panic!("expected UpdateChannel");
        };
        assert_eq!(update.nominal_hash_rate, 300.0);
    }

    #[tokio::test]
    async fn aggregated_vardiff_update_ignores_unopened_downstreams() {
        let (channel_manager_sender, channel_manager_receiver) = unbounded();
        let (_upstream_sender, upstream_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            upstream_receiver,
            channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 1, Some(1), 100.0, false);
        mark_setup_complete(&server, 1);
        register_test_downstream(&server, 2, None, 100.0, false);
        mark_setup_complete(&server, 2);
        let target = hash_rate_to_target(100.0, 5.0).unwrap();

        server
            .send_aggregated_update_channel(server.generation_epoch(), vec![(1, 1, target, 100.0)])
            .unwrap();

        let (message, _) = channel_manager_receiver.recv().await.unwrap();
        let MiningOwned::UpdateChannel(update) = message else {
            panic!("expected UpdateChannel");
        };
        assert_eq!(update.nominal_hash_rate, 100.0);
    }

    #[tokio::test]
    async fn aggregated_update_channel_saturates_a_total_past_the_f32_range() {
        let (channel_manager_sender, channel_manager_receiver) = unbounded();
        let (_upstream_sender, upstream_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            upstream_receiver,
            channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 1, Some(1), Hashrate::MAX, false);
        mark_setup_complete(&server, 1);
        register_test_downstream(&server, 2, Some(2), Hashrate::MAX, false);
        mark_setup_complete(&server, 2);

        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();

        let (message, _) = channel_manager_receiver.recv().await.unwrap();
        let MiningOwned::UpdateChannel(update) = message else {
            panic!("expected UpdateChannel");
        };
        assert_eq!(update.nominal_hash_rate, Hashrate::MAX);
    }

    #[tokio::test]
    async fn aggregated_channel_open_registers_vardiff_and_refreshes_hashrate() {
        let (channel_manager_sender, channel_manager_receiver) = unbounded();
        let (upstream_sender, upstream_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            upstream_receiver,
            channel_manager_sender,
            config,
            mode,
        );
        register_test_downstream(&server, 1, Some(1), 100.0, false);
        mark_setup_complete(&server, 1);
        register_test_downstream(&server, 2, None, 100.0, false);
        mark_setup_complete(&server, 2);
        assert!(!server.vardiff.contains_key(&2));

        server
            .send_update_channel_on_downstream_state_change()
            .await
            .unwrap();
        let (message, _) = channel_manager_receiver.recv().await.unwrap();
        let MiningOwned::UpdateChannel(update) = message else {
            panic!("expected UpdateChannel");
        };
        assert_eq!(update.nominal_hash_rate, 100.0);

        let target = hash_rate_to_target(100.0, 5.0).unwrap();
        server.request_id_to_downstream_id.insert(42, 2);
        upstream_sender
            .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                OpenExtendedMiningChannelSuccessOwned {
                    request_id: 42,
                    channel_id: 2,
                    target: target.to_le_bytes().into(),
                    extranonce_size: 4,
                    extranonce_prefix: vec![0; 4].try_into().unwrap(),
                    group_channel_id: 0,
                },
            ))
            .await
            .unwrap();

        server.handle_upstream_message(target).await.unwrap();

        assert!(server.vardiff.contains_key(&2));

        let (message, _) = channel_manager_receiver.recv().await.unwrap();
        let MiningOwned::UpdateChannel(update) = message else {
            panic!("expected UpdateChannel");
        };
        assert_eq!(update.nominal_hash_rate, 200.0);
    }

    #[tokio::test]
    async fn aggregated_bootstrap_reuses_latest_shared_job() {
        let (server_to_channel_manager_sender, _server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let config = create_test_config();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        let (first_downstream_sender, first_downstream_receiver) = unbounded();
        let (second_downstream_sender, second_downstream_receiver) = unbounded();
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .insert(1, first_downstream_sender);
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .insert(2, second_downstream_sender);
        set_test_channel_owner(&server, 7, 1);
        set_test_channel_owner(&server, 8, 2);

        channel_manager_to_server_sender
            .send(MiningOwned::SetNewPrevHash(SetNewPrevHashOwned {
                channel_id: AGGREGATED_CHANNEL_ID,
                job_id: 1,
                prev_hash: vec![0; 32].try_into().unwrap(),
                ntime_start: 0,
                nbits: 0x207fffff,
            }))
            .await
            .unwrap();
        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();

        let upstream_job = NewExtendedMiningJobOwned {
            channel_id: AGGREGATED_CHANNEL_ID,
            job_id: 1,
            ntime_start: Sv2OptionOwned::new(None),
            version: 0x20000000,
            version_rolling_allowed: true,
            merkle_path: Seq0255Owned::new(vec![]).unwrap(),
            coinbase_tx_prefix: hex::decode("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff265200162f5374726174756d2056322053524920506f6f6c2f2f08")
                .unwrap()
                .try_into()
                .unwrap(),
            coinbase_tx_suffix: hex::decode("feffffff0200f2052a01000000160014ebe1b7dcc293ccaa0ee743a86f89df8258c208fc0000000000000000266a24aa21a9ede2f61c3f71d1defd3fa999dfa36953755c690689799962b48bebd836974e8cf901000000")
                .unwrap()
                .try_into()
                .unwrap(),
        };
        let target = Target::from_le_bytes([0xff; 32]);
        channel_manager_to_server_sender
            .send(MiningOwned::NewExtendedMiningJob(upstream_job.clone()))
            .await
            .unwrap();
        server.handle_upstream_message(target).await.unwrap();
        first_downstream_receiver.try_recv().unwrap();
        second_downstream_receiver.try_recv().unwrap();
        for _ in 0..3 {
            server
                .create_keepalive_job(AGGREGATED_CHANNEL_ID, 5)
                .unwrap();
        }
        let current = server.get_last_job(AGGREGATED_CHANNEL_ID).unwrap().notify;
        let last_mutation = server.aggregated_job_mutation_time.get().unwrap();

        let mut bootstrap = upstream_job.clone();
        bootstrap.channel_id = 7;
        channel_manager_to_server_sender
            .send(MiningOwned::NewExtendedMiningJob(bootstrap.clone()))
            .await
            .unwrap();
        server.handle_upstream_message(target).await.unwrap();

        let sent = message_from_server_event(first_downstream_receiver.try_recv().unwrap());
        let json_rpc::Message::Notification(sent) = sent else {
            panic!("expected mining.notify");
        };
        let sent = server_to_client::Notify::try_from(sent).unwrap();
        assert_eq!(sent.job_id, current.job_id);
        assert_eq!(sent.time, current.time);
        assert!(
            sent.clean_jobs,
            "only the new miner starts with a clean view"
        );
        assert!(second_downstream_receiver.try_recv().is_err());
        assert_eq!(
            serde_json::to_value(json_rpc::Message::from(
                server.get_last_job(AGGREGATED_CHANNEL_ID).unwrap().notify
            ))
            .unwrap(),
            serde_json::to_value(json_rpc::Message::from(current.clone())).unwrap()
        );
        assert_eq!(
            server.aggregated_job_mutation_time.get().unwrap(),
            last_mutation
        );
        assert_eq!(server.keepalive_job_id_counter.load(Ordering::Relaxed), 3);
        assert_eq!(
            read_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| jobs.len()),
            Some(4)
        );
        assert!(
            read_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| jobs
                .get("1")
                .is_some())
            .unwrap()
        );

        let next = server
            .create_keepalive_job(AGGREGATED_CHANNEL_ID, 5)
            .unwrap();
        assert_eq!(next.time.0, current.time.0 + 5);

        // Never replace current work with an unrelated bootstrap.
        bootstrap.job_id = 2;
        channel_manager_to_server_sender
            .send(MiningOwned::NewExtendedMiningJob(bootstrap))
            .await
            .unwrap();
        server.handle_upstream_message(target).await.unwrap();
        assert!(first_downstream_receiver.try_recv().is_err());
        assert!(second_downstream_receiver.try_recv().is_err());
        assert_eq!(
            server
                .get_last_job(AGGREGATED_CHANNEL_ID)
                .unwrap()
                .notify
                .job_id,
            next.job_id
        );
    }

    #[tokio::test]
    async fn closed_downstream_does_not_abort_aggregated_difficulty_broadcast() {
        let mut config = create_test_config();
        config.downstream_difficulty_config.enable_vardiff = false;

        let (cm_sender, _cm_receiver) = unbounded();
        let (_downstream_sender, cm_receiver) = unbounded();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let tproxy_mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(addr, cm_receiver, cm_sender, config, tproxy_mode);
        let receivers = [
            (
                7,
                register_test_downstream(&server, 7, Some(9), 100.0, false),
            ),
            (
                8,
                register_test_downstream(&server, 8, Some(10), 100.0, false),
            ),
        ];

        let mut iteration_order = Vec::new();
        server
            .downstreams
            .for_each(|downstream_id, _| iteration_order.push(downstream_id));
        assert_eq!(iteration_order.len(), 2);
        let closed_id = iteration_order[0];
        let surviving_id = iteration_order[1];
        receivers
            .iter()
            .find(|(downstream_id, _)| *downstream_id == closed_id)
            .unwrap()
            .1
            .close();

        let target = hash_rate_to_target(200.0, 5.0).unwrap();
        let error = server
            .handle_set_target_message(test_set_target(AGGREGATED_CHANNEL_ID, target))
            .await
            .unwrap_err();

        assert!(matches!(error.action, Action::Disconnect(id) if id == closed_id));
        assert!(matches!(error.kind, TproxyErrorKind::ChannelErrorSender));
        assert!(
            receivers
                .iter()
                .find(|(downstream_id, _)| *downstream_id == surviving_id)
                .unwrap()
                .1
                .try_recv()
                .is_ok(),
            "a closed peer aborted the broadcast before the surviving miner received the new difficulty"
        );
    }

    #[tokio::test]
    async fn closed_downstream_does_not_shutdown_on_non_aggregated_set_target() {
        let mut config = create_test_config();
        config.downstream_difficulty_config.enable_vardiff = false;
        config.aggregate_channels = false;

        let (cm_sender, _cm_receiver) = unbounded();
        let (_downstream_sender, cm_receiver) = unbounded();
        let addr = "127.0.0.1:3333".parse().unwrap();
        let tproxy_mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(addr, cm_receiver, cm_sender, config, tproxy_mode);
        register_test_downstream(&server, 7, Some(9), 100.0, true);

        let target = hash_rate_to_target(200.0, 5.0).unwrap();
        let error = server
            .handle_set_target_message(test_set_target(9, target))
            .await
            .unwrap_err();

        assert!(matches!(error.action, Action::Disconnect(7)));
        assert!(matches!(error.kind, TproxyErrorKind::ChannelErrorSender));
    }

    /// Vardiff server whose channel manager endpoints stay open, so vardiff updates get past their
    /// `UpdateChannel` and reach the downstreams.
    fn vardiff_server(aggregated: bool) -> TestChannels {
        let (to_manager, from_server) = unbounded();
        let (to_server, from_manager) = unbounded();
        let mut config = create_test_config();
        config.aggregate_channels = aggregated;
        let server = Sv1Server::new(
            "127.0.0.1:3333".parse().unwrap(),
            from_manager,
            to_manager,
            config,
            TproxyMode::from(aggregated),
        );
        server.set_user_identity("test_user".to_string());
        (server, to_server, from_server)
    }

    fn test_set_target(channel_id: ChannelId, target: Target) -> SetTargetOwned {
        SetTargetOwned {
            channel_id,
            target: target.to_le_bytes().into(),
        }
    }

    /// Validation target of the difficulty advertised for `target`.
    fn advertised(target: Target) -> Target {
        sv1_difficulty(target).unwrap().target
    }

    /// Returns the validation target of the difficulty queued for a downstream since the last
    /// call, if any, failing if more than one was queued.
    fn queued_target(events: &Receiver<Sv1ServerEvent>) -> Option<Target> {
        let mut queued = None;
        while let Ok(event) = events.try_recv() {
            if let Sv1ServerEvent::SetDifficulty(difficulty) = event {
                assert!(
                    queued.replace(difficulty.target).is_none(),
                    "more than one difficulty queued"
                );
            }
        }
        queued
    }

    fn read_test_data<R>(
        server: &Sv1Server,
        downstream_id: DownstreamId,
        f: impl FnOnce(&mut crate::sv1::downstream::DownstreamData) -> R,
    ) -> R {
        server
            .downstreams
            .with(&downstream_id, |downstream| {
                downstream.downstream_data.with(f).unwrap()
            })
            .unwrap()
    }

    /// Sets the target vardiff wants for a downstream, as a vardiff update would.
    fn set_test_desired_target(server: &Sv1Server, downstream_id: DownstreamId, target: Target) {
        read_test_data(server, downstream_id, |data| {
            data.desired_target = Some(target)
        });
    }

    /// Opens `channel_id` for `downstream_id` as an `OpenExtendedMiningChannelSuccess` assigning
    /// `upstream_target` would.
    async fn open_test_channel(
        server: &Sv1Server,
        to_server: &Sender<MiningOwned>,
        downstream_id: DownstreamId,
        channel_id: ChannelId,
        upstream_target: Target,
        first_target: Target,
    ) {
        server.request_id_to_downstream_id.insert(42, downstream_id);
        to_server
            .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                OpenExtendedMiningChannelSuccessOwned {
                    request_id: 42,
                    channel_id,
                    target: upstream_target.to_le_bytes().into(),
                    extranonce_size: 4,
                    extranonce_prefix: vec![0; 4].try_into().unwrap(),
                    group_channel_id: 0,
                },
            ))
            .await
            .unwrap();
        server.handle_upstream_message(first_target).await.unwrap();
    }

    fn set_test_upstream_target(server: &Sv1Server, downstream_id: DownstreamId, target: Target) {
        server
            .downstreams
            .with(&downstream_id, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| data.set_upstream_target(target, downstream_id))
                    .unwrap()
            })
            .unwrap();
    }

    /// Makes the next vardiff tick see `shares` submissions over the last two minutes.
    fn set_test_vardiff_shares(server: &Sv1Server, downstream_id: DownstreamId, shares: u32) {
        use stratum_apps::stratum_core::channels_sv2::Vardiff;

        let two_minutes_ago = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            - 120;
        server.vardiff.with_mut_or_insert_with(
            downstream_id,
            || VardiffState::new().unwrap(),
            |vardiff_state| {
                vardiff_state.set_timestamp_of_last_update(two_minutes_ago);
                vardiff_state.set_shares_since_last_update(shares);
            },
        );
    }

    #[tokio::test]
    async fn easier_vardiff_target_does_not_wait_for_upstream() {
        let (server, _to_server, _channel_manager) = vardiff_server(true);
        let events = register_test_downstream(&server, 7, Some(9), 100.0, false);
        let upstream_target = hash_rate_to_target(100.0, 5.0).unwrap();
        set_test_upstream_target(&server, 7, upstream_target);

        // One share in two minutes against 5 shares/minute expected collapses the hashrate
        // estimate, so vardiff wants an easier target.
        set_test_vardiff_shares(&server, 7, 1);
        server.handle_vardiff_updates().await.unwrap();

        let target =
            queued_target(&events).expect("an easier target must be advertised immediately");
        assert!(
            target > upstream_target,
            "a larger target is easier and must preserve every upstream-valid share"
        );
    }

    #[tokio::test]
    async fn harder_vardiff_target_waits_for_the_upstream_target() {
        let (server, _to_server, _channel_manager) = vardiff_server(false);
        let events = register_test_downstream(&server, 7, Some(9), 100.0, false);
        let upstream_target = hash_rate_to_target(100.0, 5.0).unwrap();
        server
            .handle_set_target_message(test_set_target(9, upstream_target))
            .await
            .unwrap();
        assert_eq!(queued_target(&events), Some(advertised(upstream_target)));

        // Far more shares than expected raise the hashrate estimate, so vardiff wants a harder
        // target. The miner keeps the upstream target, which still credits the shares the harder
        // one would suppress.
        set_test_vardiff_shares(&server, 7, 1_000);
        server.handle_vardiff_updates().await.unwrap();
        let (hashrate, desired_target) =
            read_test_data(&server, 7, |data| (data.hashrate, data.desired_target));
        let desired_target = desired_target.unwrap();
        assert!(desired_target < upstream_target);
        assert!(
            hashrate.unwrap() > 100.0,
            "the new estimate is recorded right away"
        );
        assert_eq!(queued_target(&events), None);

        // The miner moves to it once the upstream applies it.
        server
            .handle_set_target_message(test_set_target(9, desired_target))
            .await
            .unwrap();
        assert_eq!(queued_target(&events), Some(advertised(desired_target)));
    }

    #[tokio::test]
    async fn advertised_difficulty_is_the_easier_of_vardiff_and_upstream() {
        let (server, _to_server, _channel_manager) = vardiff_server(false);
        let events = register_test_downstream(&server, 7, Some(9), 100.0, false);
        let target = |hashrate: f64| hash_rate_to_target(hashrate, 5.0).unwrap();
        // A larger target is easier: vardiff wants the target of 400 H/s, harder than the one of
        // 100 H/s.
        set_test_desired_target(&server, 7, target(400.0));

        for (upstream_target, advertised_target) in [
            // The upstream is easier than vardiff wants: the miner follows it, so it discards no
            // share the upstream would credit.
            (target(100.0), Some(target(100.0))),
            // The upstream tightens, but stays easier than vardiff wants: the miner follows it.
            (target(200.0), Some(target(200.0))),
            // The upstream is harder than vardiff wants: the miner works at the vardiff target.
            (target(800.0), Some(target(400.0))),
            // Another harder upstream target leaves the miner's difficulty unchanged.
            (target(1600.0), None),
            (target(100.0), Some(target(100.0))),
        ] {
            server
                .handle_set_target_message(test_set_target(9, upstream_target))
                .await
                .unwrap();
            assert_eq!(
                queued_target(&events),
                advertised_target.map(advertised),
                "upstream target {upstream_target}"
            );
        }
    }

    #[tokio::test]
    async fn aggregated_set_target_only_moves_miners_it_is_easier_for() {
        let (server, _to_server, _channel_manager) = vardiff_server(true);
        let target = |hashrate: f64| hash_rate_to_target(hashrate, 5.0).unwrap();
        let easy = register_test_downstream(&server, 7, Some(9), 100.0, false);
        let hard = register_test_downstream(&server, 8, Some(10), 800.0, false);
        let opening = register_test_downstream(&server, 11, None, 100.0, false);
        set_test_desired_target(&server, 7, target(100.0));
        set_test_desired_target(&server, 8, target(800.0));

        // The shared channel is harder than both miners want: each works at its vardiff target.
        server
            .handle_set_target_message(test_set_target(1, target(1600.0)))
            .await
            .unwrap();
        assert_eq!(queued_target(&easy), Some(advertised(target(100.0))));
        assert_eq!(queued_target(&hard), Some(advertised(target(800.0))));

        // An easier shared target only moves the miner that wants a harder one.
        server
            .handle_set_target_message(test_set_target(1, target(200.0)))
            .await
            .unwrap();
        assert_eq!(queued_target(&easy), None);
        assert_eq!(queued_target(&hard), Some(advertised(target(200.0))));

        // A miner whose channel is not open yet gets its upstream target when it opens.
        assert_eq!(queued_target(&opening), None);
        assert_eq!(
            read_test_data(&server, 11, |data| data.upstream_target),
            None
        );
    }

    #[tokio::test]
    async fn initial_difficulty_is_the_easier_of_vardiff_and_upstream() {
        // Vardiff starts from the configured target, which above difficulty 1 is advertised
        // rounded down to a power of two.
        let first_target = hash_rate_to_target(1e12, 5.0).unwrap();
        assert_ne!(advertised(first_target), first_target);
        // An upstream target harder than the configured one, and one easier, as a miner joining
        // a shared channel may find.
        let harder = hash_rate_to_target(2e12, 5.0).unwrap();
        let easier = hash_rate_to_target(1e11, 5.0).unwrap();

        for aggregated in [false, true] {
            for (upstream_target, advertised_target) in [(harder, first_target), (easier, easier)] {
                let (server, to_server, _channel_manager) = vardiff_server(aggregated);
                let events = register_test_downstream(&server, 7, None, 100.0, false);
                open_test_channel(&server, &to_server, 7, 9, upstream_target, first_target).await;
                assert_eq!(
                    queued_target(&events),
                    Some(advertised(advertised_target)),
                    "aggregated: {aggregated}, upstream target {upstream_target}"
                );
            }
        }
    }

    #[tokio::test]
    async fn without_vardiff_the_miner_follows_the_upstream_target() {
        let first_target = hash_rate_to_target(1e12, 5.0).unwrap();
        let assert_reported_hashrate = |server: &Sv1Server, expected: f64| {
            let hashrate = read_test_data(server, 7, |data| data.hashrate).unwrap() as f64;
            assert!((hashrate - expected).abs() / expected < 1e-3, "{hashrate}");
        };

        for aggregated in [false, true] {
            let (server, to_server, _channel_manager) = server_with_channels(aggregated);
            let events = register_test_downstream(&server, 7, None, 100.0, false);

            // The upstream assigns a target ten times easier than the configured initial one.
            let initial_target = hash_rate_to_target(1e11, 5.0).unwrap();
            open_test_channel(&server, &to_server, 7, 9, initial_target, first_target).await;
            assert_eq!(queued_target(&events), Some(advertised(initial_target)));
            assert_reported_hashrate(&server, 1e11);

            let next_target = hash_rate_to_target(4e11, 5.0).unwrap();
            server
                .handle_set_target_message(test_set_target(9, next_target))
                .await
                .unwrap();
            assert_eq!(queued_target(&events), Some(advertised(next_target)));
            assert_reported_hashrate(&server, 4e11);
        }
    }

    #[tokio::test]
    async fn job_delivers_the_latest_queued_difficulty_with_its_own_target() {
        let (server, _to_server, _channel_manager) = vardiff_server(false);
        let (_events, responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, Some(9), 100.0, false);
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        downstream
            .downstream_data
            .with(|data| data.session_state = Sv1SessionState::Ready)
            .unwrap();
        let target = |hashrate: f64| hash_rate_to_target(hashrate, 5.0).unwrap();

        // The vardiff difficulty is easier than the upstream one, and is queued until the next
        // job.
        set_test_desired_target(&server, 7, target(10.0));
        server
            .handle_set_target_message(test_set_target(9, target(100.0)))
            .await
            .unwrap();
        downstream.handle_sv1_server_message().await.unwrap();

        // Before that job, vardiff wants a difficulty harder than the upstream one, which
        // replaces the queued difficulty.
        set_test_desired_target(&server, 7, target(400.0));
        server.update_difficulty(7).unwrap();
        downstream.handle_sv1_server_message().await.unwrap();
        let queued = downstream
            .downstream_data
            .with(|data| data.cached_set_difficulty.clone().unwrap())
            .unwrap();
        assert_eq!(queued.target, advertised(target(100.0)));

        // The next job delivers it, validated against its own target.
        let notify: json_rpc::Message = serde_json::from_str(
            r#"{"id":null,"method":"mining.notify","params":["job","0000000000000000000000000000000000000000000000000000000000000000","","",[],"20000000","1d00ffff","5f5e1000",true]}"#,
        )
        .unwrap();
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&7)
            .unwrap()
            .send(Sv1ServerEvent::from(notify))
            .await
            .unwrap();
        downstream.handle_sv1_server_message().await.unwrap();

        let sent_difficulty = responses.try_recv().unwrap();
        assert_eq!(
            serde_json::to_value(sent_difficulty).unwrap(),
            serde_json::to_value(&queued.message).unwrap()
        );
        downstream
            .downstream_data
            .with(|data| {
                assert_eq!(data.target, queued.target);
                assert_eq!(
                    data.job_validation_context("job")
                        .map(|context| context.target),
                    Some(queued.target)
                );
            })
            .unwrap();
    }

    #[tokio::test]
    async fn aggregated_keepalive_respects_individual_deadlines() {
        let (server_to_channel_manager_sender, _server_to_channel_manager_receiver) = unbounded();
        let (channel_manager_to_server_sender, channel_manager_to_server_receiver) = unbounded();
        let mut config = create_test_config();
        config
            .downstream_difficulty_config
            .job_keepalive_interval_secs = 60;
        let addr = "127.0.0.1:3333".parse().unwrap();
        let mode = TproxyMode::from(config.aggregate_channels);
        let server = Sv1Server::new(
            addr,
            channel_manager_to_server_receiver,
            server_to_channel_manager_sender,
            config,
            mode,
        );
        let first_receiver = register_test_downstream(&server, 1, Some(7), 100.0, false);
        let second_receiver = register_test_downstream(&server, 2, Some(8), 100.0, false);
        for downstream_id in [1, 2] {
            server
                .downstreams
                .with(&downstream_id, |downstream| {
                    downstream
                        .downstream_data
                        .with(|data| {
                            data.session_state = Sv1SessionState::Ready;
                            // This harness observes the server-side queue directly instead of
                            // running the downstream delivery task that normally starts the
                            // keepalive timer when it forwards the original job.
                            data.keepalive_timer_anchor = Some(Instant::now());
                        })
                        .unwrap();
                })
                .unwrap();
        }

        channel_manager_to_server_sender
            .send(MiningOwned::SetNewPrevHash(SetNewPrevHashOwned {
                channel_id: AGGREGATED_CHANNEL_ID,
                job_id: 1,
                prev_hash: vec![0; 32].try_into().unwrap(),
                ntime_start: 0,
                nbits: 0x207fffff,
            }))
            .await
            .unwrap();
        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();
        channel_manager_to_server_sender
            .send(MiningOwned::NewExtendedMiningJob(
                NewExtendedMiningJobOwned {
                    channel_id: AGGREGATED_CHANNEL_ID,
                    job_id: 1,
                    ntime_start: Sv2OptionOwned::new(None),
                    version: 0x20000000,
                    version_rolling_allowed: true,
                    merkle_path: Seq0255Owned::new(vec![]).unwrap(),
                    coinbase_tx_prefix: hex::decode("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff265200162f5374726174756d2056322053524920506f6f6c2f2f08")
                        .unwrap()
                        .try_into()
                        .unwrap(),
                    coinbase_tx_suffix: hex::decode("feffffff0200f2052a01000000160014ebe1b7dcc293ccaa0ee743a86f89df8258c208fc0000000000000000266a24aa21a9ede2f61c3f71d1defd3fa999dfa36953755c690689799962b48bebd836974e8cf901000000")
                        .unwrap()
                        .try_into()
                        .unwrap(),
                },
            ))
            .await
            .unwrap();
        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();

        // Drain the original job broadcast so the next messages are the keepalive under test.
        first_receiver.recv().await.unwrap();
        second_receiver.recv().await.unwrap();

        let set_last_delivery = |downstream_id, time| {
            server
                .downstreams
                .with(&downstream_id, |downstream| {
                    downstream
                        .downstream_data
                        .with(|data| {
                            data.keepalive_timer_anchor = Some(time);
                        })
                        .unwrap();
                })
                .unwrap();
        };
        let recent_delivery = Instant::now();
        for downstream_id in [1, 2] {
            set_last_delivery(downstream_id, recent_delivery);
        }
        let history_len =
            || read_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| jobs.len()).unwrap();
        let original_time = server
            .get_last_job(AGGREGATED_CHANNEL_ID)
            .unwrap()
            .notify
            .time
            .0;
        let interval = Duration::from_secs(60);

        // No miner is due, even if the aggregate could create another job.
        server
            .aggregated_job_mutation_time
            .set(Some(Instant::now() - interval))
            .unwrap();
        server.send_keepalive_jobs(60).await.unwrap();
        assert_eq!(history_len(), 1);
        assert!(first_receiver.try_recv().is_err());
        assert!(second_receiver.try_recv().is_err());

        // A is due; B has just received work. Only A receives the newly created K1.
        set_last_delivery(1, Instant::now() - interval);
        // A fresh upstream job may still be queued while A's old deadline is due.
        // Its normal delivery must not be duplicated by the keepalive path.
        server
            .aggregated_job_mutation_time
            .set(Some(Instant::now()))
            .unwrap();
        server.send_keepalive_jobs(60).await.unwrap();
        assert!(first_receiver.try_recv().is_err());
        assert!(second_receiver.try_recv().is_err());
        assert_eq!(history_len(), 1);
        server
            .aggregated_job_mutation_time
            .set(Some(Instant::now() - interval))
            .unwrap();
        server.send_keepalive_jobs(60).await.unwrap();
        let first_keepalive = message_from_server_event(first_receiver.try_recv().unwrap());
        assert!(second_receiver.try_recv().is_err());
        assert_eq!(history_len(), 2);
        let latest = server.get_last_job(AGGREGATED_CHANNEL_ID).unwrap().notify;
        assert_eq!(latest.time.0, original_time + 60);
        assert!(!latest.clean_jobs);
        assert_eq!(
            server
                .get_last_job(AGGREGATED_CHANNEL_ID)
                .unwrap()
                .keepalive_base_time,
            original_time
        );
        assert_eq!(
            server
                .downstreams
                .with(&2, |downstream| {
                    downstream
                        .downstream_data
                        .with(|data| data.keepalive_timer_anchor)
                        .unwrap()
                })
                .unwrap(),
            Some(recent_delivery)
        );

        // B becomes due halfway through the aggregate interval. Reuse K1 without
        // advancing nTime, adding history, or restarting the aggregate timer.
        let last_mutation = Instant::now() - Duration::from_secs(30);
        server
            .aggregated_job_mutation_time
            .set(Some(last_mutation))
            .unwrap();
        set_last_delivery(2, Instant::now() - interval);
        server.send_keepalive_jobs(60).await.unwrap();
        let second_keepalive = message_from_server_event(second_receiver.try_recv().unwrap());
        assert_eq!(
            serde_json::to_value(&first_keepalive).unwrap(),
            serde_json::to_value(&second_keepalive).unwrap()
        );
        assert!(first_receiver.try_recv().is_err());
        assert_eq!(history_len(), 2);
        assert_eq!(server.keepalive_job_id_counter.load(Ordering::Relaxed), 1);
        assert_eq!(
            server.aggregated_job_mutation_time.get().unwrap(),
            Some(last_mutation)
        );

        // Successful delivery starts only that miner's next interval.
        server.send_keepalive_jobs(60).await.unwrap();
        assert!(first_receiver.try_recv().is_err());
        assert!(second_receiver.try_recv().is_err());

        // When both are due, one new K2 is shared by both.
        for downstream_id in [1, 2] {
            set_last_delivery(downstream_id, Instant::now() - interval);
        }
        server
            .aggregated_job_mutation_time
            .set(Some(Instant::now() - interval))
            .unwrap();
        server.send_keepalive_jobs(60).await.unwrap();
        assert_eq!(
            serde_json::to_value(message_from_server_event(
                first_receiver.try_recv().unwrap()
            ))
            .unwrap(),
            serde_json::to_value(message_from_server_event(
                second_receiver.try_recv().unwrap()
            ))
            .unwrap()
        );
        assert_eq!(history_len(), 3);
        assert_eq!(
            server
                .get_last_job(AGGREGATED_CHANNEL_ID)
                .unwrap()
                .notify
                .time
                .0,
            original_time + 120
        );

        // An unreachable miner remains due, but retries neither mutate shared work
        // again nor send early keepalives to the healthy miner.
        first_receiver.close();
        let failed_delivery = Instant::now() - interval;
        set_last_delivery(1, failed_delivery);
        let last_mutation = server.aggregated_job_mutation_time.get().unwrap();
        for missing_sender in [false, true] {
            if missing_sender {
                server
                    .sv1_server_io
                    .sv1_server_to_downstream_sender
                    .remove(&1);
            }
            for _ in 0..2 {
                server.send_keepalive_jobs(60).await.unwrap();
            }
            assert!(second_receiver.try_recv().is_err());
            assert_eq!(history_len(), 3);
            assert_eq!(server.keepalive_job_id_counter.load(Ordering::Relaxed), 2);
            assert_eq!(
                server.aggregated_job_mutation_time.get().unwrap(),
                last_mutation
            );
            assert_eq!(
                server
                    .downstreams
                    .with(&1, |downstream| {
                        downstream
                            .downstream_data
                            .with(|data| data.keepalive_timer_anchor)
                            .unwrap()
                    })
                    .unwrap(),
                Some(failed_delivery)
            );
        }
    }

    #[tokio::test]
    async fn keepalive_skips_miners_without_ready_channels_or_eligible_jobs() {
        for aggregated in [false, true] {
            let mut server = create_test_sv1_server();
            server.mode = TproxyMode::from(aggregated);
            let mut receivers = Vec::new();
            for id in 1..=4 {
                let channel_id = (id != 2).then_some(id as u32);
                receivers.push(register_test_downstream(
                    &server, id, channel_id, 100.0, false,
                ));
                server
                    .downstreams
                    .with(&id, |downstream| {
                        downstream
                            .downstream_data
                            .with(|data| {
                                if id != 1 {
                                    data.session_state = Sv1SessionState::Ready;
                                }
                                // Miner 3 has no keepalive-eligible job.
                                if id != 3 {
                                    data.keepalive_timer_anchor =
                                        Some(Instant::now() - Duration::from_secs(60));
                                }
                            })
                            .unwrap();
                    })
                    .unwrap();
            }
            // Only miner 4 is eligible. Non-aggregated mode must use its own channel history.
            let message: json_rpc::Message = serde_json::from_value(serde_json::json!({
                "id": null, "method": "mining.notify",
                "params": ["1", "00".repeat(32), "", "", [], "20000000", "1d00ffff", "00000001", false]
            })).unwrap();
            let json_rpc::Message::Notification(notification) = message else {
                unreachable!()
            };
            let notify = server_to_client::Notify::try_from(notification).unwrap();
            let channel_id = if aggregated { AGGREGATED_CHANNEL_ID } else { 4 };
            with_test_jobs(&server, channel_id, |jobs| {
                jobs.activate(notify.job_id.clone(), StoredSv1Job::upstream(notify), false);
            });
            server.send_keepalive_jobs(60).await.unwrap();
            for (index, receiver) in receivers.iter().enumerate() {
                assert_eq!(receiver.try_recv().is_ok(), index == 3);
            }
            assert_eq!(server.keepalive_job_id_counter.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn reused_keepalive_preserves_each_miners_context_and_prefix_pause() {
        let server = create_test_sv1_server();
        let original = test_sv1_notify("1", false);
        with_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| {
            jobs.activate(
                "1".to_string(),
                StoredSv1Job::upstream(original.clone()),
                false,
            );
        });
        let mut miners = Vec::new();
        for id in [1, 2] {
            let (_events, wire) = register_test_downstream_with_sv1_receiver(
                &server,
                id,
                Some(id as u32),
                100.0,
                false,
            );
            let downstream = server.downstreams.get_cloned(&id).unwrap();
            downstream
                .downstream_data
                .with(|data| {
                    data.session_state = Sv1SessionState::Ready;
                    data.supports_set_extranonce = true;
                    data.extranonce1 = vec![id as u8; 4].try_into().unwrap();
                    data.target = Target::from_le_bytes([id as u8; 32]);
                })
                .unwrap();
            advertise_job(&server, id, &wire, original.clone(), None).await;
            miners.push((downstream, wire));
        }

        let mut received_jobs = Vec::new();
        for (index, (downstream, wire)) in miners.iter().enumerate() {
            downstream
                .downstream_data
                .with(|data| {
                    data.keepalive_timer_anchor = Some(Instant::now() - Duration::from_secs(60));
                })
                .unwrap();
            server.send_keepalive_jobs(60).await.unwrap();
            downstream.handle_sv1_server_message().await.unwrap();
            let json_rpc::Message::Notification(message) = wire.try_recv().unwrap() else {
                panic!("expected mining.notify");
            };
            let notify = server_to_client::Notify::try_from(message).unwrap();
            assert!(!notify.clean_jobs);
            downstream
                .downstream_data
                .with(|data| {
                    let old = data.job_validation_context("1").unwrap();
                    let keepalive = data.job_validation_context(&notify.job_id).unwrap();
                    assert_eq!(keepalive.extranonce, old.extranonce);
                    assert_eq!(keepalive.target, old.target);
                    assert_eq!(keepalive.extranonce2_len, old.extranonce2_len);
                    assert_eq!(
                        keepalive.extranonce,
                        vec![(index + 1) as u8; 4].try_into().unwrap()
                    );
                })
                .unwrap();
            received_jobs.push(serde_json::to_value(json_rpc::Message::from(notify)).unwrap());
        }
        assert_eq!(received_jobs[0], received_jobs[1]);
        assert_eq!(server.keepalive_job_id_counter.load(Ordering::Relaxed), 1);

        // A prefix change pauses keepalives both while the event is queued and after
        // it is consumed, until a matching new-prefix job is delivered.
        server
            .handle_upstream_extranonce_change(
                stratum_apps::stratum_core::mining_sv2::SetExtranoncePrefixOwned {
                    channel_id: 1,
                    extranonce_prefix: vec![9; 4].try_into().unwrap(),
                },
            )
            .await
            .unwrap();
        server.send_keepalive_jobs(60).await.unwrap();
        miners[0].0.handle_sv1_server_message().await.unwrap();
        assert!(miners[0].1.try_recv().is_err());
        server.send_keepalive_jobs(60).await.unwrap();
        for (downstream, wire) in &miners {
            assert!(wire.is_empty());
            assert!(
                downstream
                    .downstream_data
                    .with(|data| { data.job_validation_context("1").is_some() })
                    .unwrap()
            );
        }
        assert!(
            miners[0]
                .0
                .downstream_data
                .with(|data| data.keepalive_timer_anchor.is_none())
                .unwrap()
        );
        assert_eq!(server.keepalive_job_id_counter.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_sv1_server_counters() {
        let server = create_test_sv1_server();

        // Test initial values
        assert_eq!(server.miner_counter.load(Ordering::SeqCst), 0);
        assert_eq!(server.sequence_counter.load(Ordering::SeqCst), 1);

        // Test incrementing
        let miner_id = server.miner_counter.fetch_add(1, Ordering::SeqCst);
        assert_eq!(miner_id, 0);
        assert_eq!(server.miner_counter.load(Ordering::SeqCst), 1);

        // sequence_counter starts at 1, so first share gets sequence 1
        let seq_id = server.sequence_counter.fetch_add(1, Ordering::SeqCst);
        assert_eq!(seq_id, 1);
        assert_eq!(server.sequence_counter.load(Ordering::SeqCst), 2);
    }

    type TestChannels = (
        Sv1Server,
        Sender<MiningOwned>,
        Receiver<(MiningOwned, Option<ShareOrigin>)>,
    );

    pub(super) fn server_with_channels(aggregated: bool) -> TestChannels {
        let (to_manager, from_server) = unbounded();
        let (to_server, from_manager) = unbounded();
        let mut config = create_test_config();
        config.aggregate_channels = aggregated;
        config.downstream_difficulty_config.enable_vardiff = false;
        let server = Sv1Server::new(
            "127.0.0.1:3333".parse().unwrap(),
            from_manager,
            to_manager,
            config,
            TproxyMode::from(aggregated),
        );
        server.set_user_identity("test_user".to_string());
        (server, to_server, from_server)
    }

    /// Feeds a `SetNewPrevHash` and a job for `channel_id`, as the channel manager would.
    async fn feed_job_state(
        server: &Sv1Server,
        to_server: &Sender<MiningOwned>,
        channel_id: ChannelId,
    ) {
        let target = Target::from_le_bytes([0xff; 32]);
        to_server
            .send(MiningOwned::SetNewPrevHash(test_prevhash(channel_id)))
            .await
            .unwrap();
        server.handle_upstream_message(target).await.unwrap();
        to_server
            .send(MiningOwned::NewExtendedMiningJob(NewExtendedMiningJobOwned {
                channel_id,
                job_id: 0,
                ntime_start: Sv2OptionOwned::new(Some(1)),
                version: 0x20000000,
                version_rolling_allowed: true,
                merkle_path: Seq0255Owned::new(vec![]).unwrap(),
                coinbase_tx_prefix: hex::decode("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff265200162f5374726174756d2056322053524920506f6f6c2f2f08").unwrap().try_into().unwrap(),
                coinbase_tx_suffix: hex::decode("feffffff0200f2052a01000000160014ebe1b7dcc293ccaa0ee743a86f89df8258c208fc0000000000000000266a24aa21a9ede2f61c3f71d1defd3fa999dfa36953755c690689799962b48bebd836974e8cf901000000").unwrap().try_into().unwrap(),
            }))
            .await
            .unwrap();
        server.handle_upstream_message(target).await.unwrap();
    }

    fn test_prevhash(channel_id: ChannelId) -> SetNewPrevHashOwned {
        SetNewPrevHashOwned {
            channel_id,
            job_id: 0,
            prev_hash: vec![0; 32].try_into().unwrap(),
            ntime_start: 1,
            nbits: 0x207fffff,
        }
    }

    fn has_job_state(server: &Sv1Server, channel_id: ChannelId) -> bool {
        server
            .channels
            .with(&channel_id, |channel| {
                channel.prevhash.is_some() && channel.jobs.is_some()
            })
            .unwrap_or(false)
    }

    #[tokio::test]
    async fn non_aggregated_downstream_disconnect_releases_its_channel_job_state() {
        let (server, to_server, _from_server) = server_with_channels(false);
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        register_test_downstream(&server, 8, Some(10), 100.0, false);
        for channel_id in [9, 10] {
            feed_job_state(&server, &to_server, channel_id).await;
        }

        server.handle_downstream_disconnect(7).await.unwrap();

        assert!(!server.channels.contains_key(&9));
        assert!(has_job_state(&server, 10));
    }

    #[tokio::test]
    async fn non_aggregated_upstream_close_releases_the_channel_job_state() {
        let (server, to_server, _from_server) = server_with_channels(false);
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        feed_job_state(&server, &to_server, 9).await;

        to_server
            .send(MiningOwned::CloseChannel(CloseChannelOwned {
                channel_id: 9,
                reason_code: Str0255Owned::try_from("upstream closed channel".to_string()).unwrap(),
            }))
            .await
            .unwrap();
        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();

        assert!(!server.channels.contains_key(&9));
    }

    #[tokio::test]
    async fn non_aggregated_job_state_is_not_stored_for_a_channel_without_a_downstream() {
        let (server, to_server, _from_server) = server_with_channels(false);
        // Messages can still be queued for a channel that has just closed.
        feed_job_state(&server, &to_server, 9).await;

        assert!(!server.channels.contains_key(&9));
    }

    #[test]
    fn job_state_is_only_stored_while_its_channel_exists() {
        let (server, _to_server, _from_server) = server_with_channels(false);
        let notify = test_sv1_notify("1", true);
        assert!(!server.store_prevhash(&test_prevhash(9)));
        assert!(!server.store_job(9, &notify, true));
        assert!(!server.channels.contains_key(&9));

        set_test_channel_owner(&server, 9, 7);
        assert!(server.store_prevhash(&test_prevhash(9)));
        assert!(server.store_job(9, &notify, true));

        // The channel closes after the job was read, before it is stored.
        server.channels.remove(&9);
        assert!(!server.store_job(9, &notify, false));
        assert!(!server.channels.contains_key(&9));
    }

    #[tokio::test]
    async fn aggregated_downstream_disconnect_keeps_the_shared_job_state() {
        let (server, to_server, _from_server) = server_with_channels(true);
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        feed_job_state(&server, &to_server, AGGREGATED_CHANNEL_ID).await;

        server.handle_downstream_disconnect(7).await.unwrap();

        assert!(has_job_state(&server, AGGREGATED_CHANNEL_ID));
        assert!(!server.channels.contains_key(&9));
    }

    #[tokio::test]
    async fn downstream_churn_leaves_no_downstream_state_behind() {
        for aggregated in [false, true] {
            let (server, to_server, _from_server) = server_with_channels(aggregated);
            for cycle in 0..32 {
                let downstream_id = 7 + cycle;
                // Like SRI Pool, this upstream never reuses channel IDs.
                let channel_id = 1_000 + cycle as ChannelId;
                register_test_downstream(&server, downstream_id, Some(channel_id), 100.0, false);
                let job_channel_id = if aggregated {
                    AGGREGATED_CHANNEL_ID
                } else {
                    channel_id
                };
                feed_job_state(&server, &to_server, job_channel_id).await;
                server
                    .handle_downstream_disconnect(downstream_id)
                    .await
                    .unwrap();
            }

            assert!(server.downstreams.is_empty());
            assert!(server.request_id_to_downstream_id.is_empty());
            assert!(
                server
                    .sv1_server_io
                    .sv1_server_to_downstream_sender
                    .is_empty()
            );
            // Aggregated mode keeps one shared entry for the upstream channel.
            assert_eq!(server.channels.len(), usize::from(aggregated));
        }
    }

    #[tokio::test]
    async fn configured_history_cap_reaches_shared_jobs_and_downstream_validation() {
        use stratum_apps::stratum_core::channels_sv2::client::MAX_PAST_JOBS;

        for aggregated in [false, true] {
            for cap in [2, MAX_PAST_JOBS + 10] {
                let (mut server, to_server, _from_server) = server_with_channels(aggregated);
                server.config.max_past_jobs = Some(cap);
                let (_events, responses) =
                    register_test_downstream_with_sv1_receiver(&server, 7, Some(9), 100.0, false);
                let downstream = server.downstreams.get_cloned(&7).unwrap();
                downstream
                    .downstream_data
                    .with(|data| {
                        data.session_state = Sv1SessionState::Ready;
                    })
                    .unwrap();
                let job_channel = if aggregated { AGGREGATED_CHANNEL_ID } else { 9 };
                let target = Target::from_le_bytes([0xff; 32]);
                to_server
                    .send(MiningOwned::SetNewPrevHash(SetNewPrevHashOwned {
                        channel_id: job_channel,
                        job_id: 0,
                        prev_hash: vec![0; 32].try_into().unwrap(),
                        ntime_start: 1,
                        nbits: 0x207fffff,
                    }))
                    .await
                    .unwrap();
                server.handle_upstream_message(target).await.unwrap();

                for job_id in 0..cap as u32 + 2 {
                    to_server.send(MiningOwned::NewExtendedMiningJob(NewExtendedMiningJobOwned {
                        channel_id: job_channel,
                        job_id,
                        ntime_start: Sv2OptionOwned::new(Some(1)),
                        version: 0x20000000,
                        version_rolling_allowed: true,
                        merkle_path: Seq0255Owned::new(vec![]).unwrap(),
                        coinbase_tx_prefix: hex::decode("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff265200162f5374726174756d2056322053524920506f6f6c2f2f08").unwrap().try_into().unwrap(),
                        coinbase_tx_suffix: hex::decode("feffffff0200f2052a01000000160014ebe1b7dcc293ccaa0ee743a86f89df8258c208fc0000000000000000266a24aa21a9ede2f61c3f71d1defd3fa999dfa36953755c690689799962b48bebd836974e8cf901000000").unwrap().try_into().unwrap(),
                    })).await.unwrap();
                    server.handle_upstream_message(target).await.unwrap();
                    downstream.handle_sv1_server_message().await.unwrap();
                    let json_rpc::Message::Notification(sent) = responses.try_recv().unwrap()
                    else {
                        panic!("expected mining.notify");
                    };
                    let sent = server_to_client::Notify::try_from(sent).unwrap();
                    assert_eq!(sent.job_id, job_id.to_string());
                }

                read_test_jobs(&server, job_channel, |jobs| {
                    assert_eq!(jobs.len(), cap + 1);
                    assert!(jobs.get("0").is_none());
                    assert!(jobs.get("1").is_some());
                })
                .unwrap();
                downstream
                    .downstream_data
                    .with(|data| {
                        assert_eq!(data.job_validation_contexts.len(), cap + 1);
                        assert!(data.job_validation_contexts.get("0").is_none());
                        assert!(data.job_validation_contexts.get("1").is_some());
                    })
                    .unwrap();
            }
        }
    }

    async fn receive_request(
        server: &Sv1Server,
        message: json_rpc::Message,
    ) -> TproxyResult<(), error::Sv1Server> {
        server
            .sv1_server_io
            .downstream_to_sv1_server_sender
            .send((7, message))
            .await
            .unwrap();
        server.handle_downstream_message().await
    }

    #[tokio::test]
    async fn invalid_initial_requests_allocate_no_channel_or_pending_state() {
        for aggregated in [false, true] {
            for wire in [
                r#"{"id":1,"method":"mining.foobar","params":[]}"#,
                r#"{"id":1,"method":"mining.subscribe","params":[123]}"#,
                r#"{"id":1,"method":"mining.authorize","params":[123, ""]}"#,
                r#"{"id":1,"method":"mining.configure","params":null}"#,
                r#"{"id":1,"method":"mining.extranonce.subscribe","params":[]}"#,
                r#"{"id":1,"method":"mining.suggest_difficulty","params":[1]}"#,
                r#"{"id":1,"result":true,"error":null}"#,
            ] {
                let (server, _to_server, from_server) = server_with_channels(aggregated);
                let _events = register_test_downstream(&server, 7, None, 100.0, false);
                let error = receive_request(&server, serde_json::from_str(wire).unwrap())
                    .await
                    .unwrap_err();
                assert!(matches!(error.action, Action::Disconnect(7)), "{wire}");
                assert!(
                    from_server.is_empty(),
                    "invalid request opened a channel: {wire}"
                );
                assert!(server.request_id_to_downstream_id.is_empty());
                server
                    .downstreams
                    .with(&7, |downstream| {
                        downstream
                            .downstream_data
                            .with(|data| {
                                assert!(data.queued_sv1_handshake_messages.is_empty());
                                assert!(data.channel_id.is_none());
                            })
                            .unwrap();
                    })
                    .unwrap();
                server
                    .handle_error_action("admission test", &error, &CancellationToken::new())
                    .await;
                assert!(server.downstreams.is_empty());
                assert!(
                    server
                        .sv1_server_io
                        .sv1_server_to_downstream_sender
                        .is_empty()
                );
                assert!(server.vardiff.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn submit_before_subscribe_returns_code_25_without_opening_channel() {
        let (server, _to_server, from_server) = server_with_channels(false);
        let (_events, responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);

        receive_request(&server, serde_json::from_str(r#"{"id":1,"method":"mining.submit","params":["worker","job","00000000","00000001","00000000"]}"#).unwrap()).await.unwrap();

        let response = responses.recv().await.unwrap();
        let json_rpc::Message::ErrorResponse(response) = response else {
            panic!("expected mining.submit error response");
        };
        assert_eq!(response.id, 1);
        assert_eq!(response.error.unwrap().code, 25);
        assert!(from_server.is_empty());
        assert!(server.request_id_to_downstream_id.is_empty());
        #[cfg(feature = "monitoring")]
        assert_eq!(
            stratum_apps::monitoring::Sv1ClientsMonitoring::get_sv1_share_totals(&server)
                .rejected_not_subscribed,
            1
        );
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        assert!(data.queued_sv1_handshake_messages.is_empty());
                        assert!(data.channel_id.is_none());
                    })
                    .unwrap();
            })
            .unwrap();
    }

    #[tokio::test]
    async fn unauthorized_worker_returns_code_24_without_disconnect() {
        let (server, _to_server, _from_server) = server_with_channels(false);
        let (_events, responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, Some(42), 100.0, false);
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.session_state = Sv1SessionState::Starting {
                            subscribed: true,
                            authorized: false,
                        };
                    })
                    .unwrap();
            })
            .unwrap();

        receive_request(&server, serde_json::from_str(r#"{"id":1,"method":"mining.submit","params":["worker","job","00000000","00000001","00000000"]}"#).unwrap()).await.unwrap();

        let response = responses.recv().await.unwrap();
        let json_rpc::Message::ErrorResponse(response) = response else {
            panic!("expected mining.submit error response");
        };
        assert_eq!(response.id, 1);
        assert_eq!(response.error.unwrap().code, 24);
        assert!(server.downstreams.contains_key(&7));
    }

    #[tokio::test]
    async fn accepted_setup_is_parsed_before_open_and_dispatched_after_success() {
        let configure = r#"{"id":1,"method":"mining.configure","params":[["version-rolling"],{"version-rolling.mask":"1fffe000","version-rolling.min-bit-count":2}]}"#;
        let authorize = r#"{"id":3,"method":"mining.authorize","params":["worker",""]}"#;
        for aggregated in [false, true] {
            // Preserve the subscribe forms supported by sv1_api, including BOSminer variants.
            for params in [
                "[]",
                r#"["miner/1.0"]"#,
                r#"["miner/1.0","01020304"]"#,
                r#"["bosminer",null]"#,
                r#"["bosminer",null,"url",null]"#,
            ] {
                let subscribe =
                    format!(r#"{{"id":2,"method":"mining.subscribe","params":{params}}}"#);
                for sequence in [
                    vec![configure, subscribe.as_str(), authorize],
                    vec![subscribe.as_str(), authorize],
                    vec![authorize, subscribe.as_str()],
                ] {
                    let (server, to_server, from_server) = server_with_channels(aggregated);
                    let (_events, responses) =
                        register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);
                    for wire in &sequence {
                        receive_request(&server, serde_json::from_str(wire).unwrap())
                            .await
                            .unwrap();
                    }
                    let (MiningOwned::OpenExtendedMiningChannel(open), _) =
                        from_server.try_recv().unwrap()
                    else {
                        panic!("expected channel open");
                    };
                    assert!(from_server.is_empty(), "only one open per miner");
                    assert!(
                        responses.is_empty(),
                        "subscribe must wait for the real extranonce"
                    );
                    server
                        .downstreams
                        .with(&7, |downstream| {
                            downstream
                                .downstream_data
                                .with(|data| {
                                    assert!(!data.session_state.setup_complete());
                                    assert!(
                                        data.version_rolling_mask.is_none(),
                                        "parsing must not execute configure"
                                    );
                                })
                                .unwrap()
                        })
                        .unwrap();
                    let target = hash_rate_to_target(100.0, 5.0).unwrap();
                    to_server
                        .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                            OpenExtendedMiningChannelSuccessOwned {
                                request_id: open.request_id,
                                channel_id: 9,
                                target: target.to_le_bytes().into(),
                                extranonce_size: 4,
                                extranonce_prefix: vec![1, 2, 3, 4].try_into().unwrap(),
                                group_channel_id: 0,
                            },
                        ))
                        .await
                        .unwrap();
                    server.handle_upstream_message(target).await.unwrap();
                    for wire in sequence {
                        let input: serde_json::Value = serde_json::from_str(wire).unwrap();
                        let json_rpc::Message::OkResponse(response) = responses.try_recv().unwrap()
                        else {
                            panic!("expected setup response");
                        };
                        assert_eq!(serde_json::json!(response.id), input["id"]);
                        if response.id == 2 {
                            assert_eq!(response.result[1], "01020304");
                            assert_eq!(response.result[2], 4);
                        }
                    }
                    assert!(responses.is_empty());
                    assert!(server.request_id_to_downstream_id.is_empty());
                    server
                        .downstreams
                        .with(&7, |downstream| {
                            downstream
                                .downstream_data
                                .with(|data| {
                                    assert!(data.session_state.setup_complete());
                                    assert!(data.queued_sv1_handshake_messages.is_empty());
                                })
                                .unwrap()
                        })
                        .unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn job_cached_during_setup_is_delivered_with_the_initial_difficulty() {
        let (server, to_server, from_server) = server_with_channels(true);
        let (events, responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        for wire in [
            r#"{"id":1,"method":"mining.subscribe","params":[]}"#,
            r#"{"id":2,"method":"mining.authorize","params":["worker",""]}"#,
        ] {
            receive_request(&server, serde_json::from_str(wire).unwrap())
                .await
                .unwrap();
        }
        let (MiningOwned::OpenExtendedMiningChannel(open), _) = from_server.try_recv().unwrap()
        else {
            panic!("expected channel open");
        };

        // Shared jobs reach every connected miner, so one can arrive while the miner's channel is
        // still opening. The downstream caches it until setup completes.
        server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&7)
            .unwrap()
            .send(Sv1ServerEvent::Notify(Arc::new(test_sv1_notify(
                "shared", true,
            ))))
            .await
            .unwrap();
        let target = hash_rate_to_target(1e12, 5.0).unwrap();
        to_server
            .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                OpenExtendedMiningChannelSuccessOwned {
                    request_id: open.request_id,
                    channel_id: 9,
                    target: target.to_le_bytes().into(),
                    extranonce_size: 4,
                    extranonce_prefix: vec![1, 2, 3, 4].try_into().unwrap(),
                    group_channel_id: 0,
                },
            ))
            .await
            .unwrap();
        server.handle_upstream_message(target).await.unwrap();
        while !events.is_empty() {
            downstream.handle_sv1_server_message().await.unwrap();
        }

        // The miner gets both setup responses, then the cached job with its difficulty.
        let delivered: Vec<String> = std::iter::from_fn(|| responses.try_recv().ok())
            .map(|message| match message {
                json_rpc::Message::Notification(notification) => notification.method,
                json_rpc::Message::OkResponse(_) => "response".to_string(),
                other => panic!("unexpected message {other:?}"),
            })
            .collect();
        assert_eq!(
            delivered,
            [
                "response",
                "response",
                "mining.set_difficulty",
                "mining.notify"
            ]
        );
        downstream
            .downstream_data
            .with(|data| {
                assert_eq!(
                    data.job_validation_context("shared")
                        .map(|context| context.target),
                    Some(advertised(target))
                );
            })
            .unwrap();
    }

    #[tokio::test]
    async fn repeated_setup_and_premature_submit_never_open_a_second_channel() {
        let (server, _to_server, from_server) = server_with_channels(false);
        let (_events, responses) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);
        for _ in 0..3 {
            receive_request(
                &server,
                serde_json::from_str(r#"{"id":1,"method":"mining.subscribe","params":[]}"#)
                    .unwrap(),
            )
            .await
            .unwrap();
        }
        assert_eq!(from_server.len(), 1);
        receive_request(&server, serde_json::from_str(r#"{"id":2,"method":"mining.submit","params":["worker","job","00000000","00000001","00000000"]}"#).unwrap()).await.unwrap();
        let response = responses.recv().await.unwrap();
        let json_rpc::Message::ErrorResponse(response) = response else {
            panic!("expected mining.submit error response");
        };
        assert_eq!(response.id, 2);
        assert_eq!(response.error.unwrap().code, 25);
        assert_eq!(from_server.len(), 1);
        assert_eq!(server.request_id_to_downstream_id.len(), 1);
    }

    async fn advertise_job(
        server: &Sv1Server,
        downstream_id: usize,
        responses: &Receiver<json_rpc::Message>,
        notify: server_to_client::Notify,
        next_target: Option<Target>,
    ) {
        let downstream = server.downstreams.get_cloned(&downstream_id).unwrap();
        let events = server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&downstream_id)
            .unwrap();
        if let Some(target) = next_target {
            // Synthetic targets make share acceptance/rejection deterministic. This test exercises
            // the difficulty/notify boundary; target-to-difficulty conversion is tested separately.
            events
                .send(Sv1ServerEvent::SetDifficulty(Sv1Difficulty {
                    message: server_to_client::SetDifficulty { value: 1.0 }.into(),
                    target,
                }))
                .await
                .unwrap();
            downstream.handle_sv1_server_message().await.unwrap();
            assert!(responses.is_empty(), "difficulty waits for its notify");
        }
        events
            .send(Sv1ServerEvent::Notify(Arc::new(notify.clone())))
            .await
            .unwrap();
        downstream.handle_sv1_server_message().await.unwrap();
        if next_target.is_some() {
            let json_rpc::Message::Notification(difficulty) = responses.try_recv().unwrap() else {
                panic!("expected difficulty");
            };
            assert_eq!(difficulty.method, "mining.set_difficulty");
        }
        let json_rpc::Message::Notification(sent) = responses.try_recv().unwrap() else {
            panic!("expected job");
        };
        let sent = server_to_client::Notify::try_from(sent).unwrap();
        assert_eq!(sent.job_id, notify.job_id);
        assert_eq!(sent.clean_jobs, notify.clean_jobs);
    }

    async fn submit_old_job(
        server: &Sv1Server,
        downstream_id: usize,
        responses: &Receiver<json_rpc::Message>,
        forwarded: &Receiver<(MiningOwned, Option<ShareOrigin>)>,
        nonce: u32,
        expected_error: Option<i32>,
    ) {
        let request = client_to_server::Submit {
            user_name: "worker".to_string(),
            job_id: "1".to_string(),
            extra_nonce2: vec![0; 16].try_into().unwrap(),
            time: HexU32Be(1),
            nonce: HexU32Be(nonce),
            version_bits: None,
            id: 42,
        };
        server
            .sv1_server_io
            .downstream_to_sv1_server_sender
            .send((downstream_id, request.into()))
            .await
            .unwrap();
        server.handle_downstream_message().await.unwrap();
        let response = serde_json::to_value(responses.try_recv().unwrap()).unwrap();
        assert_eq!(response["id"], 42);
        match expected_error {
            Some(code) => {
                assert_eq!(response["error"][0], code);
                assert!(response["result"].is_null());
                assert!(
                    forwarded.is_empty(),
                    "rejected work must not reach ChannelManager"
                );
            }
            None => {
                assert_eq!(response["result"], true);
                assert!(response["error"].is_null());
                assert!(matches!(
                    forwarded.try_recv().unwrap().0,
                    MiningOwned::SubmitSharesExtended(_)
                ));
                assert!(forwarded.is_empty());
            }
        }
    }

    // Loupe #228 / sv2-apps #832: exercise the actual per-miner notification FIFO, the SV1
    // response path, and the ChannelManager boundary, even while the shared job still exists.
    #[tokio::test]
    async fn advertised_clean_jobs_invalidate_only_the_recipient_and_cannot_be_revived_by_difficulty()
     {
        for aggregated in [false, true] {
            for easier in [false, true] {
                let (server, _to_server, forwarded) = server_with_channels(aggregated);
                let max_target = Target::from_le_bytes([0xff; 32]);
                let zero_target = Target::from_le_bytes([0; 32]);
                let (old_target, new_target) = if easier {
                    (zero_target, max_target)
                } else {
                    (max_target, zero_target)
                };
                let mut miners = Vec::new();
                for (id, channel_id) in [(7, 9), (8, 10)] {
                    let (_events, responses) = register_test_downstream_with_sv1_receiver(
                        &server,
                        id,
                        Some(channel_id),
                        100.0,
                        false,
                    );
                    server
                        .downstreams
                        .with(&id, |downstream| {
                            downstream
                                .downstream_data
                                .with(|data| {
                                    data.session_state = Sv1SessionState::Ready;
                                    data.sv1_username = "worker".to_string();
                                    data.extranonce1 = vec![1, 2, 3, 4].try_into().unwrap();
                                    data.extranonce2_len = 16;
                                    data.target = if id == 7 { old_target } else { max_target };
                                    data.version_rolling_mask = None;
                                })
                                .unwrap()
                        })
                        .unwrap();
                    let job_channel = if aggregated {
                        AGGREGATED_CHANNEL_ID
                    } else {
                        channel_id
                    };
                    with_test_jobs(&server, job_channel, |jobs| {
                        for name in ["1", "2", "3", "4"] {
                            let job = test_sv1_notify(name, false);
                            jobs.activate(name.to_string(), StoredSv1Job::upstream(job), false);
                        }
                    });
                    advertise_job(&server, id, &responses, test_sv1_notify("1", false), None).await;
                    miners.push(responses);
                }
                let before_clean_error = if easier { Some(23) } else { None };
                submit_old_job(&server, 7, &miners[0], &forwarded, 0, before_clean_error).await;

                // An ordinary difficulty transition is not a clean job. Old work still uses its
                // original target, whether the new target is easier or harder.
                advertise_job(
                    &server,
                    7,
                    &miners[0],
                    test_sv1_notify("2", false),
                    Some(new_target),
                )
                .await;
                submit_old_job(&server, 7, &miners[0], &forwarded, 1, before_clean_error).await;

                // Only miner 7 receives a clean transition. Its old shares must now be stale,
                // including ones that would satisfy the easiest possible current target.
                advertise_job(
                    &server,
                    7,
                    &miners[0],
                    test_sv1_notify("3", true),
                    Some(new_target),
                )
                .await;
                submit_old_job(&server, 7, &miners[0], &forwarded, 2, Some(21)).await;
                advertise_job(
                    &server,
                    7,
                    &miners[0],
                    test_sv1_notify("4", false),
                    Some(max_target),
                )
                .await;
                submit_old_job(&server, 7, &miners[0], &forwarded, 3, Some(21)).await;

                // The other miner never received clean_jobs=true and can still submit the old job.
                submit_old_job(&server, 8, &miners[1], &forwarded, 4, None).await;
            }
        }
    }

    type GenerationTestChannels = (
        Sv1Server,
        Sender<MiningOwned>,
        Receiver<(MiningOwned, Option<ShareOrigin>)>,
        Sender<GenerationEvent>,
    );

    fn server_with_generation_control(aggregated: bool) -> GenerationTestChannels {
        let (server, to_server, from_server) = server_with_channels(aggregated);
        let (events, events_receiver) = unbounded();
        let server = server.with_generation_control(events_receiver, from_server.clone());
        (server, to_server, from_server, events)
    }

    fn close_channel(channel_id: ChannelId) -> MiningOwned {
        MiningOwned::CloseChannel(CloseChannelOwned {
            channel_id,
            reason_code: Str0255Owned::try_from("test".to_string()).unwrap(),
        })
    }

    async fn connect(server: &Sv1Server) {
        server
            .handle_generation_event(GenerationEvent::Connected {
                fallback_token: CancellationToken::new(),
            })
            .await
            .unwrap();
    }

    async fn end_generation(server: &Sv1Server) {
        server
            .handle_generation_event(GenerationEvent::Ended { drained: None })
            .await
            .unwrap();
    }

    /// Registers a ready miner 7 on channel `channel_id` whose job channel has `job_id` active.
    fn ready_miner_with_job(
        server: &Sv1Server,
        channel_id: ChannelId,
        job_id: &str,
    ) -> (Receiver<Sv1ServerEvent>, Receiver<json_rpc::Message>) {
        let (events, wire) =
            register_test_downstream_with_sv1_receiver(server, 7, Some(channel_id), 100.0, false);
        let epoch = server.generation_epoch();
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.session_state = Sv1SessionState::Ready;
                        data.channel_epoch = epoch;
                    })
                    .unwrap()
            })
            .unwrap();
        with_test_jobs(server, server.resolve_channel_id(channel_id), |jobs| {
            jobs.activate(
                job_id.to_string(),
                StoredSv1Job::upstream(test_sv1_notify(job_id, true)),
                true,
            )
        });
        (events, wire)
    }

    #[tokio::test]
    async fn generation_end_discards_its_messages_and_disconnects_miners() {
        let (server, to_server, from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        register_test_downstream(&server, 7, Some(9), 100.0, false);
        server.request_id_to_downstream_id.insert(3, 7);
        to_server.send(close_channel(9)).await.unwrap();
        server
            .send_to_channel_manager((close_channel(9), None))
            .unwrap();

        end_generation(&server).await;

        assert!(
            to_server.is_empty(),
            "the ended generation's messages are discarded"
        );
        assert!(
            from_server.is_empty(),
            "requests for the ended generation are discarded"
        );
        assert!(server.channels.is_empty());
        assert!(server.request_id_to_downstream_id.is_empty());
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        assert_eq!(
            downstream.downstream_data.with(|d| d.channel_id).unwrap(),
            None
        );
        assert!(downstream.is_disconnected());

        server
            .send_to_channel_manager((close_channel(9), None))
            .unwrap();
        assert!(
            from_server.is_empty(),
            "nothing reaches a channel manager between generations"
        );
    }

    #[tokio::test]
    async fn channel_opens_wait_for_the_next_generation() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        register_test_downstream(&server, 7, None, 100.0, false);
        receive_request(
            &server,
            serde_json::from_str(r#"{"id":1,"method":"mining.subscribe","params":[]}"#).unwrap(),
        )
        .await
        .unwrap();
        assert!(
            from_server.is_empty(),
            "no channel manager to open a channel with"
        );

        connect(&server).await;
        server.send_pending_channel_opens().await.unwrap();
        assert!(matches!(
            from_server.try_recv(),
            Ok((MiningOwned::OpenExtendedMiningChannel(_), _))
        ));
        assert!(from_server.is_empty(), "one open per waiting miner");
    }

    #[tokio::test]
    async fn fallback_request_ends_only_the_current_generation() {
        let (server, _to_server, _from_server, _events) = server_with_generation_control(false);
        let token = CancellationToken::new();
        server
            .handle_generation_event(GenerationEvent::Connected {
                fallback_token: token.clone(),
            })
            .await
            .unwrap();
        let cancellation_token = CancellationToken::new();
        let control = server
            .handle_error_action(
                "fallback test",
                &TproxyError::fallback(TproxyErrorKind::ChannelNotFound),
                &cancellation_token,
            )
            .await;
        assert!(matches!(control, LoopControl::Continue));
        assert!(token.is_cancelled());
        assert!(!cancellation_token.is_cancelled());
    }

    #[tokio::test]
    async fn without_a_hold_window_a_generation_end_disconnects_miners() {
        let (server, _to_server, _from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        let _ = ready_miner_with_job(&server, 9, "job");
        end_generation(&server).await;
        assert!(server.downstreams.get_cloned(&7).unwrap().is_disconnected());
    }

    #[tokio::test]
    async fn a_disconnect_racing_a_generation_end_tells_no_later_channel_manager() {
        for aggregated in [false, true] {
            let (mut server, _to_server, from_server, _events) =
                server_with_generation_control(aggregated);
            server.config.downstream_difficulty_config.enable_vardiff = true;
            connect(&server).await;
            let _miner = ready_miner_with_job(&server, 9, "job");
            // The miner's task reads its channel under this generation...
            let epoch = server.generation_epoch();

            // ...the generation ends and the next one connects before it sends anything...
            end_generation(&server).await;
            connect(&server).await;
            assert!(from_server.is_empty());
            // ...still holding channel 9 as it read it, which the new channel manager may
            // already have handed to another miner...
            server
                .downstreams
                .with(&7, |downstream| {
                    downstream
                        .downstream_data
                        .with(|data| {
                            data.channel_id = Some(9);
                            data.channel_epoch = epoch;
                        })
                        .unwrap()
                })
                .unwrap();

            // ...so neither the CloseChannel for channel 9 nor the aggregate without this miner
            // may reach the new channel manager.
            server
                .handle_downstream_disconnect_in(epoch, 7)
                .await
                .unwrap();
            assert!(
                from_server.is_empty(),
                "stale message reached the next channel manager: {:?}",
                from_server.try_recv()
            );
        }
    }

    #[tokio::test]
    async fn a_disconnect_closes_a_channel_reattached_in_a_later_generation() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        let _miner = ready_miner_with_job(&server, 9, "job");
        let epoch = server.generation_epoch();
        end_generation(&server).await;
        connect(&server).await;
        // The miner re-attached to channel 9 of the new generation after its task read `epoch`.
        let current = server.generation_epoch();
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.channel_id = Some(9);
                        data.channel_epoch = current;
                    })
                    .unwrap()
            })
            .unwrap();

        server
            .handle_downstream_disconnect_in(epoch, 7)
            .await
            .unwrap();
        assert!(matches!(
            from_server.try_recv(),
            Ok((MiningOwned::CloseChannel(close), _)) if close.channel_id == 9
        ));
    }

    #[tokio::test]
    async fn a_disconnect_within_its_generation_closes_the_channel() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        let _miner = ready_miner_with_job(&server, 9, "job");
        server.handle_downstream_disconnect(7).await.unwrap();
        assert!(matches!(
            from_server.try_recv(),
            Ok((MiningOwned::CloseChannel(close), _)) if close.channel_id == 9
        ));
    }

    #[tokio::test]
    async fn generation_end_is_acknowledged_once_the_shared_queue_is_drained() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        server
            .send_to_channel_manager((close_channel(9), None))
            .unwrap();
        let (drained, drained_receiver) = tokio::sync::oneshot::channel();
        server
            .handle_generation_event(GenerationEvent::Ended {
                drained: Some(drained),
            })
            .await
            .unwrap();
        drained_receiver.await.unwrap();
        assert!(from_server.is_empty());
    }

    /// The acknowledgement tells the runtime it may start the next channel manager, so nothing
    /// of the ended generation may still be queued when it is sent. The queues are filled so that
    /// draining them takes much longer than waking the thread waiting for the acknowledgement.
    #[test]
    fn generation_end_is_acknowledged_only_after_both_queues_are_drained() {
        const QUEUED: usize = 100_000;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (server, to_server, from_server, _events) = server_with_generation_control(false);
        runtime.block_on(connect(&server));
        for _ in 0..QUEUED {
            server
                .send_to_channel_manager((close_channel(9), None))
                .unwrap();
            to_server.try_send(close_channel(9)).unwrap();
        }
        let (drained, drained_receiver) = tokio::sync::oneshot::channel();
        let acknowledged = std::thread::spawn({
            let from_server = from_server.clone();
            let from_manager = server.sv1_server_io.channel_manager_receiver.clone();
            move || {
                drained_receiver.blocking_recv().unwrap();
                (from_server.len(), from_manager.len())
            }
        });
        std::thread::sleep(Duration::from_millis(100));

        runtime
            .block_on(server.handle_generation_event(GenerationEvent::Ended {
                drained: Some(drained),
            }))
            .unwrap();

        assert_eq!(acknowledged.join().unwrap(), (0, 0));
    }

    #[cfg(feature = "monitoring")]
    #[tokio::test]
    async fn shares_whose_upstream_went_away_are_counted_as_dropped() {
        use stratum_apps::{
            monitoring::{Sv1ClientsMonitoring, Sv1ShareDropReason},
            stratum_core::mining_sv2::SubmitSharesExtendedOwned,
        };

        let share = || {
            (
                MiningOwned::SubmitSharesExtended(SubmitSharesExtendedOwned {
                    channel_id: 9,
                    sequence_number: 0,
                    job_id: 1,
                    nonce: 0,
                    ntime: 1,
                    version: 0x2000_0000,
                    extranonce: vec![0; 4].try_into().unwrap(),
                }),
                None,
            )
        };
        let gone = |server: &Sv1Server| {
            server
                .get_sv1_share_drops()
                .dropped(Sv1ShareDropReason::UpstreamGone)
        };

        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        let fallback_token = CancellationToken::new();
        server
            .handle_generation_event(GenerationEvent::Connected {
                fallback_token: fallback_token.clone(),
            })
            .await
            .unwrap();
        let epoch = server.generation_epoch();

        // Queued for a live generation: handed to its channel manager, not counted.
        server.send_to_channel_manager_in(epoch, share()).unwrap();
        assert_eq!(gone(&server), 0);

        // The fallback has started: refused. Other messages are refused too, but are no shares.
        fallback_token.cancel();
        server.send_to_channel_manager_in(epoch, share()).unwrap();
        server
            .send_to_channel_manager_in(epoch, (close_channel(9), None))
            .unwrap();
        assert_eq!(gone(&server), 1);

        // The first share was still queued when the generation ended.
        assert_eq!(from_server.len(), 1);
        end_generation(&server).await;
        assert!(from_server.is_empty());
        assert_eq!(gone(&server), 2);

        // Between generations nothing is accepted by an upstream.
        server.send_to_channel_manager(share()).unwrap();
        server
            .send_to_channel_manager((close_channel(9), None))
            .unwrap();
        assert_eq!(gone(&server), 3);
        assert_eq!(server.get_sv1_share_drops().below_upstream_target, 0);
    }

    #[tokio::test]
    async fn nothing_reaches_the_channel_manager_once_its_fallback_has_started() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        let fallback_token = CancellationToken::new();
        server
            .handle_generation_event(GenerationEvent::Connected {
                fallback_token: fallback_token.clone(),
            })
            .await
            .unwrap();
        let epoch = server.generation_epoch();
        // The fallback has started but the server has not handled `Ended` yet.
        fallback_token.cancel();

        server
            .send_to_channel_manager_in(epoch, (close_channel(9), None))
            .unwrap();
        assert!(
            from_server.is_empty(),
            "a message reached a channel manager that is going away: {:?}",
            from_server.try_recv()
        );
    }

    #[tokio::test]
    async fn a_late_disconnect_leaves_the_next_owner_of_its_channel_id_mapped() {
        let (server, _to_server, _from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        let _miner = ready_miner_with_job(&server, 9, "job");
        let epoch = server.generation_epoch();
        end_generation(&server).await;
        connect(&server).await;
        // Miner 7's task still holds channel 9 from the old generation, which the new one has
        // handed to miner 8.
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.channel_id = Some(9);
                        data.channel_epoch = epoch;
                    })
                    .unwrap()
            })
            .unwrap();
        set_test_channel_owner(&server, 9, 8);

        server
            .handle_downstream_disconnect_in(epoch, 7)
            .await
            .unwrap();
        assert_eq!(server.channel_owner(9), Some(8));
    }

    #[tokio::test]
    async fn unanswered_channel_open_asks_the_miner_to_reconnect() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        let (_events, _wire) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);
        server.handle_open_channel_request(7).await.unwrap();
        assert!(from_server.try_recv().is_ok());
        let downstream = server.downstreams.get_cloned(&7).unwrap();

        server.expire_channel_opens(Instant::now());
        assert!(!downstream.was_asked_to_reconnect());
        server.expire_channel_opens(Instant::now() + CHANNEL_OPEN_TIMEOUT);
        assert!(downstream.was_asked_to_reconnect());
        assert!(server.request_id_to_downstream_id.is_empty());
        assert!(server.open_requested_at.is_empty());
    }

    /// The open request a fresh downstream 7 sends: (server, to_server, from_server, events,
    /// request_id, downstream).
    async fn open_requested_for_7() -> (
        Sv1Server,
        Sender<MiningOwned>,
        Receiver<(MiningOwned, Option<ShareOrigin>)>,
        Sender<GenerationEvent>,
        u32,
        Downstream,
    ) {
        let (server, to_server, from_server, events) = server_with_generation_control(false);
        connect(&server).await;
        let (miner_events, wire) =
            register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);
        // Keep the miner's channels open for the test's lifetime.
        std::mem::forget((miner_events, wire));
        server.handle_open_channel_request(7).await.unwrap();
        let request_id = match from_server.try_recv() {
            Ok((MiningOwned::OpenExtendedMiningChannel(open), _)) => open.request_id,
            other => panic!("expected the channel open, got {other:?}"),
        };
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        (
            server,
            to_server,
            from_server,
            events,
            request_id,
            downstream,
        )
    }

    fn open_success(request_id: u32, channel_id: ChannelId, target: Target) -> MiningOwned {
        MiningOwned::OpenExtendedMiningChannelSuccess(OpenExtendedMiningChannelSuccessOwned {
            request_id,
            channel_id,
            target: target.to_le_bytes().into(),
            extranonce_size: 4,
            extranonce_prefix: vec![0; 4].try_into().unwrap(),
            group_channel_id: 0,
        })
    }

    /// An answer to a request this server does not know: a log-only `RequestIdNotFound`.
    fn unknown_request_error(request_id: u32) -> MiningOwned {
        MiningOwned::OpenMiningChannelError(OpenMiningChannelErrorOwned {
            request_id,
            error_code: ERROR_CODE_OPEN_MINING_CHANNEL_CHANNEL_CAPACITY_EXHAUSTED
                .try_into()
                .unwrap(),
        })
    }

    #[tokio::test]
    async fn an_answer_already_queued_is_not_expired_as_unanswered() {
        let (server, to_server, _from_server, _events, request_id, downstream) =
            open_requested_for_7().await;
        let first_target = Target::from_le_bytes([0xff; 32]);

        // The answer has arrived from the upstream, but the main loop has not processed it yet.
        to_server
            .send(open_success(request_id, 9, first_target))
            .await
            .unwrap();
        let control = server
            .sweep_channel_opens(
                first_target,
                Instant::now() + CHANNEL_OPEN_TIMEOUT,
                &CancellationToken::new(),
            )
            .await;

        assert!(matches!(control, LoopControl::Continue));
        assert!(!downstream.was_asked_to_reconnect());
        assert!(server.request_id_to_downstream_id.is_empty());
        assert!(server.open_requested_at.is_empty());
    }

    #[tokio::test]
    async fn a_bad_upstream_message_does_not_leave_a_later_answer_unprocessed() {
        let (server, to_server, _from_server, _events, request_id, downstream) =
            open_requested_for_7().await;
        let first_target = Target::from_le_bytes([0xff; 32]);

        to_server.send(unknown_request_error(999)).await.unwrap();
        to_server
            .send(open_success(request_id, 9, first_target))
            .await
            .unwrap();
        let control = server
            .sweep_channel_opens(
                first_target,
                Instant::now() + CHANNEL_OPEN_TIMEOUT,
                &CancellationToken::new(),
            )
            .await;

        // The log-only error does not stop the drain: the answer behind it was processed.
        assert!(matches!(control, LoopControl::Continue));
        assert!(!downstream.was_asked_to_reconnect());
        assert!(server.request_id_to_downstream_id.is_empty());
        assert!(server.open_requested_at.is_empty());
    }

    // A log-only error in the drain does not skip the expiry pass.
    #[tokio::test]
    async fn an_unknown_answer_ahead_of_an_unanswered_open_does_not_stop_its_expiry() {
        let (server, to_server, _from_server, _events, _request_id, downstream) =
            open_requested_for_7().await;
        let first_target = Target::from_le_bytes([0xff; 32]);

        // Only an answer to some other, unknown request is queued; 7's open is truly unanswered.
        to_server.send(unknown_request_error(999)).await.unwrap();
        let control = server
            .sweep_channel_opens(
                first_target,
                Instant::now() + CHANNEL_OPEN_TIMEOUT,
                &CancellationToken::new(),
            )
            .await;

        assert!(matches!(control, LoopControl::Continue));
        assert!(
            downstream.was_asked_to_reconnect(),
            "the unanswered open still expires"
        );
        assert!(server.open_requested_at.is_empty());
    }

    // A shutdown error after a log-only error in the same drain is acted on.
    #[tokio::test]
    async fn a_shutdown_after_a_log_only_error_in_the_same_drain_is_acted_on() {
        let (server, to_server, from_server, _events, _request_id, _downstream) =
            open_requested_for_7().await;
        let first_target = Target::from_le_bytes([0xff; 32]);

        to_server.send(unknown_request_error(999)).await.unwrap();
        // A success for an unknown request on an unrouted channel makes the server release that
        // channel upstream; with the channel manager gone, that send fails with a shutdown error.
        to_server
            .send(open_success(998, 77, first_target))
            .await
            .unwrap();
        from_server.close();
        let token = CancellationToken::new();
        let control = server
            .sweep_channel_opens(first_target, Instant::now(), &token)
            .await;

        assert!(matches!(control, LoopControl::Break));
        assert!(token.is_cancelled(), "the shutdown was acted on");
    }

    // The drain takes only what was queued when the sweep started: messages that arrive while it
    // runs are left for the main loop, so a continuous upstream flood cannot keep it there.
    #[tokio::test]
    async fn the_sweep_drain_leaves_messages_that_arrive_during_it_for_the_main_loop() {
        let (server, to_server, _from_server, _events, _request_id, _downstream) =
            open_requested_for_7().await;
        let first_target = Target::from_le_bytes([0xff; 32]);
        const QUEUED: u32 = 100;
        const ARRIVING: u32 = 50;
        for id in 0..QUEUED {
            to_server
                .send(unknown_request_error(10_000 + id))
                .await
                .unwrap();
        }

        // One more message arrives after each of the first ARRIVING handled by the drain.
        let mut arrived = 0;
        let control = server
            .drain_pending_upstream_messages_with(first_target, &CancellationToken::new(), || {
                if arrived < ARRIVING {
                    to_server
                        .try_send(unknown_request_error(20_000 + arrived))
                        .unwrap();
                    arrived += 1;
                }
            })
            .await;

        assert!(matches!(control, LoopControl::Continue));
        assert_eq!(arrived, ARRIVING);
        assert_eq!(
            server.sv1_server_io.channel_manager_receiver.len(),
            ARRIVING as usize,
            "every message that arrived during the drain is still queued"
        );
    }

    // A pending generation event stops the drain, so nothing queued after the boundary is handled
    // before the main loop's generation arm, and the old generation's opens are not expired by
    // this sweep.
    #[tokio::test]
    async fn a_pending_generation_event_stops_the_sweep_drain() {
        let (server, to_server, _from_server, events, request_id, downstream) =
            open_requested_for_7().await;
        let first_target = Target::from_le_bytes([0xff; 32]);

        events
            .send(GenerationEvent::Ended { drained: None })
            .await
            .unwrap();
        to_server
            .send(open_success(request_id, 9, first_target))
            .await
            .unwrap();
        let control = server
            .sweep_channel_opens(
                first_target,
                Instant::now() + CHANNEL_OPEN_TIMEOUT,
                &CancellationToken::new(),
            )
            .await;

        assert!(matches!(control, LoopControl::Continue));
        assert_eq!(
            server.sv1_server_io.channel_manager_receiver.len(),
            1,
            "the message after the boundary is left for the main loop"
        );
        assert!(!downstream.was_asked_to_reconnect());
        assert!(
            !server.open_requested_at.is_empty(),
            "expiry waits for the generation arm"
        );
    }

    // When both queues have messages, the upstream and the miners take turns: a miner's share is
    // answered within two turns however much upstream traffic is queued ahead of it.
    #[tokio::test]
    async fn a_share_is_answered_within_two_turns_of_a_busy_upstream() {
        let first_target = Target::from_le_bytes([0xff; 32]);
        for mut upstream_turn in [true, false] {
            let (server, to_server, _from_server) = server_with_channels(false);
            let (_events, responses) =
                register_test_downstream_with_sv1_receiver(&server, 7, None, 100.0, false);
            for id in 0..10 {
                to_server
                    .send(unknown_request_error(10_000 + id))
                    .await
                    .unwrap();
            }
            // Answered at once (code 25: not subscribed), without any upstream round trip.
            server
                .sv1_server_io
                .downstream_to_sv1_server_sender
                .send((
                    7,
                    serde_json::from_str(
                        r#"{"id":1,"method":"mining.submit","params":["worker","job","00000000","00000001","00000000"]}"#,
                    )
                    .unwrap(),
                ))
                .await
                .unwrap();

            for _ in 0..2 {
                let _ = server
                    .relay_one_message(first_target, &mut upstream_turn)
                    .await;
            }

            let Ok(json_rpc::Message::ErrorResponse(response)) = responses.try_recv() else {
                panic!("the share was not answered within two turns");
            };
            assert_eq!(response.id, 1);
            assert!(
                server.sv1_server_io.channel_manager_receiver.len() >= 9,
                "at most one upstream message went before the share"
            );
        }
    }

    #[tokio::test]
    async fn vardiff_updates_read_before_a_generation_end_do_not_reach_the_next_one() {
        for aggregated in [false, true] {
            let (mut server, _to_server, from_server, _events) =
                server_with_generation_control(aggregated);
            server.config.downstream_difficulty_config.enable_vardiff = true;
            connect(&server).await;
            let _miner = ready_miner_with_job(&server, 9, "job");
            let epoch = server.generation_epoch();
            let target = hash_rate_to_target(100.0, 5.0).unwrap();

            end_generation(&server).await;
            connect(&server).await;
            server
                .send_update_channel_messages(epoch, vec![(7, 9, target, 100.0)])
                .unwrap();
            assert!(
                from_server.is_empty(),
                "stale UpdateChannel reached the next channel manager"
            );

            // The miner has a channel again under the new generation.
            server
                .downstreams
                .with(&7, |downstream| {
                    downstream
                        .downstream_data
                        .with(|data| data.channel_id = Some(9))
                        .unwrap()
                })
                .unwrap();
            server
                .send_update_channel_messages(
                    server.generation_epoch(),
                    vec![(7, 9, target, 100.0)],
                )
                .unwrap();
            assert!(matches!(
                from_server.try_recv(),
                Ok((MiningOwned::UpdateChannel(_), _))
            ));
        }
    }

    #[tokio::test]
    async fn a_share_accepted_between_generations_is_not_forwarded() {
        let (server, _to_server, from_server, _events) = server_with_generation_control(false);
        connect(&server).await;
        let _miner = ready_miner_with_job(&server, 9, "1");
        end_generation(&server).await;
        let share = SubmitShareWithChannelId {
            channel_id: 9,
            downstream_id: 7,
            share: client_to_server::Submit {
                user_name: "worker".to_string(),
                job_id: "1".to_string(),
                extra_nonce2: vec![0; 4].try_into().unwrap(),
                time: HexU32Be(1),
                nonce: HexU32Be(1),
                version_bits: None,
                id: 1,
            },
            extranonce: vec![0; 12],
            extranonce2_len: 4,
            version_rolling_mask: None,
            job_version: Some(0x2000_0000),
        };

        server.handle_submit_shares(share).await.unwrap();
        assert!(from_server.is_empty());
    }

    fn holding_server(aggregated: bool) -> GenerationTestChannels {
        let (server, to_server, from_server) = server_with_channels(aggregated);
        let (events, events_receiver) = unbounded();
        let mut server = server.with_generation_control(events_receiver, from_server.clone());
        server.config.upstream_loss_hold_secs = 60;
        (server, to_server, from_server, events)
    }

    /// A holding server with vardiff on, whose miner 7 is ready on channel 9 working at the
    /// difficulty vardiff wants for it.
    async fn holding_vardiff_miner(
        aggregated: bool,
        desired_target: Target,
    ) -> (GenerationTestChannels, Receiver<Sv1ServerEvent>) {
        let (server, to_server, from_server) = vardiff_server(aggregated);
        let (events, events_receiver) = unbounded();
        let mut server = server.with_generation_control(events_receiver, from_server.clone());
        server.config.upstream_loss_hold_secs = 60;
        connect(&server).await;
        let (miner_events, _wire) = ready_miner_with_job(&server, 9, "job");
        read_test_data(&server, 7, |data| {
            data.desired_target = Some(desired_target);
            data.target = advertised(desired_target);
            data.advertised_target = Some(advertised(desired_target));
            data.set_upstream_target(desired_target, 7);
        });
        ((server, to_server, from_server, events), miner_events)
    }

    /// Moves the held miner 7 onto a new generation whose channel 11 has `upstream_target`, and
    /// returns what its task is told.
    async fn reattach_held_miner(
        server: &Sv1Server,
        to_server: &Sender<MiningOwned>,
        from_server: &Receiver<(MiningOwned, Option<ShareOrigin>)>,
        upstream_target: Target,
    ) -> MiningOwned {
        connect(server).await;
        server.send_pending_channel_opens().await.unwrap();
        let Ok((MiningOwned::OpenExtendedMiningChannel(open), _)) = from_server.try_recv() else {
            panic!("expected the held miner's channel to be reopened");
        };
        to_server
            .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                OpenExtendedMiningChannelSuccessOwned {
                    request_id: open.request_id,
                    channel_id: 11,
                    target: upstream_target.to_le_bytes().into(),
                    extranonce_size: 4,
                    extranonce_prefix: vec![5; 4].try_into().unwrap(),
                    group_channel_id: 0,
                },
            ))
            .await
            .unwrap();
        server
            .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
            .await
            .unwrap();
        MiningOwned::OpenExtendedMiningChannel(open)
    }

    #[tokio::test]
    async fn generation_end_holds_miners_and_rejects_their_shares() {
        for aggregated in [false, true] {
            let (server, _to_server, from_server, _events) = holding_server(aggregated);
            connect(&server).await;
            let (events, wire) = ready_miner_with_job(&server, 9, "job");

            let follow_up = server
                .handle_generation_event(GenerationEvent::Ended { drained: None })
                .await
                .unwrap();
            assert!(matches!(follow_up, GenerationFollowUp::StartHold));
            assert!(server.is_holding());
            let downstream = server.downstreams.get_cloned(&7).unwrap();
            assert!(
                !downstream.is_disconnected(),
                "a held miner stays connected"
            );
            downstream
                .downstream_data
                .with(|data| {
                    assert!(data.held);
                    assert_eq!(data.channel_id, None);
                })
                .unwrap();
            assert!(matches!(events.try_recv(), Ok(Sv1ServerEvent::Hold)));

            receive_request(
                &server,
                serde_json::from_str(
                    r#"{"id":5,"method":"mining.submit","params":["worker","job","00000000","00000001","00000000"]}"#,
                )
                .unwrap(),
            )
            .await
            .unwrap();
            let response = serde_json::to_value(wire.try_recv().unwrap()).unwrap();
            assert_eq!(response["id"], serde_json::json!(5));
            assert_eq!(response["error"][0], serde_json::json!(21), "{response}");
            assert!(
                from_server.is_empty(),
                "held shares never reach a channel manager"
            );
            assert!(
                !downstream.is_disconnected(),
                "a submit while held is not a protocol error"
            );
            assert_eq!(server.hold.rejected_shares.load(Ordering::Relaxed), 1);
            #[cfg(feature = "monitoring")]
            assert_eq!(
                stratum_apps::monitoring::Sv1ClientsMonitoring::get_sv1_share_totals(&server)
                    .rejected_job_not_found,
                1
            );
        }
    }

    #[tokio::test]
    async fn held_miners_are_asked_for_keepalive_jobs_until_reattached() {
        let (server, _to_server, _from_server, _events) = holding_server(false);
        connect(&server).await;
        let (events, _wire) = ready_miner_with_job(&server, 9, "job");
        end_generation(&server).await;
        assert!(matches!(events.try_recv(), Ok(Sv1ServerEvent::Hold)));

        server.send_hold_keepalives(Duration::from_secs(30)).await;
        server.send_hold_keepalives(Duration::from_secs(30)).await;
        let mut counters = Vec::new();
        while let Ok(event) = events.try_recv() {
            let Sv1ServerEvent::HoldKeepalive {
                counter,
                interval_secs,
            } = event
            else {
                panic!("expected keep-alive requests only");
            };
            assert_eq!(interval_secs, 30);
            counters.push(counter);
        }
        assert_eq!(counters.len(), 2);
        assert_ne!(counters[0], counters[1], "each keep-alive is a new job");

        // Still held after the next generation connects, until its channel is re-opened.
        connect(&server).await;
        server.send_hold_keepalives(Duration::from_secs(30)).await;
        assert!(matches!(
            events.try_recv(),
            Ok(Sv1ServerEvent::HoldKeepalive { .. })
        ));
    }

    #[tokio::test]
    async fn held_miners_reopen_their_channel_with_the_same_identity_and_difficulty() {
        let desired = hash_rate_to_target(100.0, 5.0).unwrap();
        let ((server, to_server, from_server, _events), events) =
            holding_vardiff_miner(false, desired).await;
        server.set_user_identity("test_user".to_string());
        read_test_data(&server, 7, |data| data.miner_id = Some(4));
        let retained_target = read_test_data(&server, 7, |data| data.target);
        let old_extranonce = read_test_data(&server, 7, |data| data.extranonce1.clone());
        end_generation(&server).await;
        server
            .downstreams
            .get_cloned(&7)
            .unwrap()
            .handle_sv1_server_message()
            .await
            .unwrap();

        // The new upstream opens the channel at the target requested for it, as the learned
        // hashrate implies.
        let open = reattach_held_miner(&server, &to_server, &from_server, desired).await;
        let MiningOwned::OpenExtendedMiningChannel(open) = open else {
            unreachable!()
        };
        assert!(!server.is_holding());
        assert_eq!(open.user_identity.as_utf8_or_hex(), "test_user.miner4");
        assert_eq!(open.nominal_hash_rate, 100.0, "the learned hashrate");

        let Ok(Sv1ServerEvent::Reattach {
            extranonce1,
            extranonce2_len,
        }) = events.try_recv()
        else {
            panic!("expected the re-attach");
        };
        assert_eq!(extranonce1, vec![5; 4].try_into().unwrap());
        assert_eq!(extranonce2_len, 4);
        assert_eq!(
            queued_target(&events),
            Some(retained_target),
            "the difficulty is repeated"
        );
        read_test_data(&server, 7, |data| {
            assert!(!data.held);
            assert_eq!(data.channel_id, Some(11));
            assert_eq!(data.target, retained_target);
            assert_eq!(
                data.desired_target,
                Some(desired),
                "vardiff's target is kept"
            );
            assert_eq!(data.miner_id, Some(4));
            assert_eq!(
                data.extranonce1, old_extranonce,
                "the miner's own task compares the new extranonce with the one it has"
            );
        });
        server.send_pending_channel_opens().await.unwrap();
        assert!(!server.has_pending_channel_opens(), "re-attach finished");
    }

    /// Holds miner 7 with a job recorded while it was held, as an aggregated broadcast does, and
    /// moves it onto a generation that assigns `vec![5; 4]`. Returns whether the job's context
    /// survived the re-attach.
    async fn held_job_context_survives_reattach(
        aggregated: bool,
        miner_prefix: Extranonce,
        miner_extranonce2_len: usize,
    ) -> bool {
        let told = (miner_prefix.clone(), miner_extranonce2_len);
        held_job_context_survives_reattach_of(aggregated, miner_prefix, miner_extranonce2_len, told)
            .await
    }

    /// Like `held_job_context_survives_reattach`, with the miner's task not yet having processed
    /// `Hold`: `extranonce1` still holds `miner_prefix`, while `told` is what the miner was
    /// actually given.
    async fn held_job_context_survives_reattach_of(
        aggregated: bool,
        miner_prefix: Extranonce,
        miner_extranonce2_len: usize,
        told: (Extranonce, usize),
    ) -> bool {
        let (server, to_server, from_server, _events) = holding_server(aggregated);
        connect(&server).await;
        let _miner = ready_miner_with_job(&server, 9, "job");
        end_generation(&server).await;
        read_test_data(&server, 7, |data| {
            data.extranonce1 = miner_prefix.clone();
            data.extranonce2_len = miner_extranonce2_len;
            data.miner_extranonce = Some(told.clone());
            data.job_validation_contexts.activate(
                "broadcast".to_string(),
                Sv1JobValidationContext {
                    extranonce: told.0,
                    extranonce2_len: miner_extranonce2_len,
                    target: Target::from_le_bytes([0xff; 32]),
                },
                false,
            );
        });
        reattach_held_miner(
            &server,
            &to_server,
            &from_server,
            Target::from_le_bytes([0xff; 32]),
        )
        .await;
        read_test_data(&server, 7, |data| {
            data.job_validation_context("broadcast").is_some()
        })
    }

    #[tokio::test]
    async fn a_reattach_to_a_new_prefix_invalidates_jobs_recorded_while_held() {
        for aggregated in [false, true] {
            let old_prefix: Extranonce = vec![1; 4].try_into().unwrap();
            assert!(
                !held_job_context_survives_reattach(aggregated, old_prefix.clone(), 4).await,
                "a different prefix"
            );
            let longer_prefix: Extranonce = vec![5; 6].try_into().unwrap();
            assert!(
                !held_job_context_survives_reattach(aggregated, longer_prefix, 4).await,
                "a different prefix length"
            );
            assert!(
                !held_job_context_survives_reattach(aggregated, vec![5; 4].try_into().unwrap(), 6)
                    .await,
                "a different extranonce2 length"
            );
        }
    }

    #[tokio::test]
    async fn a_reattach_is_judged_by_the_extranonce_the_miner_was_told() {
        let told: Extranonce = vec![5; 4].try_into().unwrap();
        let stale: Extranonce = vec![1; 4].try_into().unwrap();
        for aggregated in [false, true] {
            assert!(
                held_job_context_survives_reattach_of(
                    aggregated,
                    stale.clone(),
                    4,
                    (told.clone(), 4)
                )
                .await,
                "the new prefix is the one the miner was told"
            );
            assert!(
                !held_job_context_survives_reattach_of(
                    aggregated,
                    told.clone(),
                    4,
                    (stale.clone(), 4)
                )
                .await,
                "the new prefix is not the one the miner was told"
            );
        }
    }

    #[tokio::test]
    async fn a_reattach_to_the_same_prefix_keeps_jobs_recorded_while_held() {
        for aggregated in [false, true] {
            assert!(
                held_job_context_survives_reattach(aggregated, vec![5; 4].try_into().unwrap(), 4)
                    .await
            );
        }
    }

    #[tokio::test]
    async fn a_held_miner_is_advertised_no_harder_a_difficulty_than_the_new_upstream_allows() {
        // vardiff wants a harder target than the new upstream's channel accepts.
        let desired = hash_rate_to_target(1_000_000.0, 5.0).unwrap();
        let upstream_target = hash_rate_to_target(100.0, 5.0).unwrap();
        let ((server, to_server, from_server, _events), events) =
            holding_vardiff_miner(false, desired).await;
        end_generation(&server).await;
        server
            .downstreams
            .get_cloned(&7)
            .unwrap()
            .handle_sv1_server_message()
            .await
            .unwrap();

        reattach_held_miner(&server, &to_server, &from_server, upstream_target).await;
        let _ = events.try_recv();
        assert_eq!(queued_target(&events), Some(advertised(upstream_target)));
        read_test_data(&server, 7, |data| {
            assert_eq!(
                data.desired_target,
                Some(desired),
                "vardiff keeps its target"
            );
            assert_eq!(data.upstream_target, Some(upstream_target));
        });
    }

    #[tokio::test]
    async fn a_held_miner_without_vardiff_follows_the_new_upstream_target() {
        let (server, to_server, from_server, _events) = holding_server(false);
        connect(&server).await;
        let (events, _wire) = ready_miner_with_job(&server, 9, "job");
        let old_upstream_target = hash_rate_to_target(100.0, 5.0).unwrap();
        read_test_data(&server, 7, |data| {
            data.set_upstream_target(old_upstream_target, 7);
            data.advertised_target = Some(advertised(old_upstream_target));
        });
        end_generation(&server).await;
        server
            .downstreams
            .get_cloned(&7)
            .unwrap()
            .handle_sv1_server_message()
            .await
            .unwrap();

        let new_upstream_target = hash_rate_to_target(5_000.0, 5.0).unwrap();
        reattach_held_miner(&server, &to_server, &from_server, new_upstream_target).await;
        let _ = events.try_recv();
        assert_eq!(
            queued_target(&events),
            Some(advertised(new_upstream_target))
        );
        read_test_data(&server, 7, |data| assert_eq!(data.desired_target, None));
    }

    #[tokio::test]
    async fn a_difficulty_waiting_for_its_job_when_the_generation_ends_is_dropped() {
        let desired = hash_rate_to_target(100.0, 5.0).unwrap();
        let ((server, _to_server, _from_server, _events), _miner_events) =
            holding_vardiff_miner(false, desired).await;
        let downstream = server.downstreams.get_cloned(&7).unwrap();
        let sender = server
            .sv1_server_io
            .sv1_server_to_downstream_sender
            .get_cloned(&7)
            .unwrap();
        let pending = sv1_difficulty(hash_rate_to_target(1.0, 5.0).unwrap()).unwrap();
        sender
            .send(Sv1ServerEvent::SetDifficulty(pending))
            .await
            .unwrap();
        end_generation(&server).await;
        let kept = read_test_data(&server, 7, |data| data.target);

        downstream.handle_sv1_server_message().await.unwrap();
        downstream.handle_sv1_server_message().await.unwrap();
        read_test_data(&server, 7, |data| {
            assert!(data.cached_set_difficulty.is_none());
            assert_eq!(data.advertised_target, None);
            assert_eq!(
                data.target, kept,
                "the miner keeps the difficulty it works at"
            );
        });
    }

    #[tokio::test]
    async fn a_held_miners_unusable_hashrate_is_not_sent_upstream() {
        for unusable in [Hashrate::NAN, Hashrate::INFINITY, -1.0, 0.0] {
            let (server, _to_server, from_server, _events) = holding_server(false);
            connect(&server).await;
            let _miner = ready_miner_with_job(&server, 9, "job");
            read_test_data(&server, 7, |data| data.hashrate = Some(unusable));
            end_generation(&server).await;
            connect(&server).await;
            server.send_pending_channel_opens().await.unwrap();

            let Ok((MiningOwned::OpenExtendedMiningChannel(open), _)) = from_server.try_recv()
            else {
                panic!("expected the held miner's channel to be reopened");
            };
            assert_eq!(
                open.nominal_hash_rate,
                server
                    .config
                    .downstream_difficulty_config
                    .min_individual_miner_hashrate,
                "{unusable} falls back to the configured minimum"
            );
        }
    }

    #[tokio::test]
    async fn a_reattach_refreshes_the_aggregate_once_when_it_finishes() {
        let (server, to_server, from_server) = vardiff_server(true);
        let (events, events_receiver) = unbounded();
        let mut server = server.with_generation_control(events_receiver, from_server.clone());
        server.config.upstream_loss_hold_secs = 60;
        let _events = events;
        connect(&server).await;
        for (downstream_id, channel_id) in [(7, 9), (8, 10)] {
            register_test_downstream(&server, downstream_id, Some(channel_id), 100.0, false);
            mark_setup_complete(&server, downstream_id);
        }
        end_generation(&server).await;
        connect(&server).await;
        assert!(server.hold.reattaching.load(Ordering::Acquire));

        server.send_pending_channel_opens().await.unwrap();
        let mut requests = Vec::new();
        while let Ok((MiningOwned::OpenExtendedMiningChannel(open), _)) = from_server.try_recv() {
            requests.push(open.request_id);
        }
        assert_eq!(requests.len(), 2);
        for (i, request_id) in requests.into_iter().enumerate() {
            to_server
                .send(MiningOwned::OpenExtendedMiningChannelSuccess(
                    OpenExtendedMiningChannelSuccessOwned {
                        request_id,
                        channel_id: 20 + i as u32,
                        target: Target::from_le_bytes([0xff; 32]).to_le_bytes().into(),
                        extranonce_size: 4,
                        extranonce_prefix: vec![i as u8; 4].try_into().unwrap(),
                        group_channel_id: 0,
                    },
                ))
                .await
                .unwrap();
            server
                .handle_upstream_message(Target::from_le_bytes([0xff; 32]))
                .await
                .unwrap();
        }
        assert!(
            from_server.is_empty(),
            "no aggregate update per re-attached miner"
        );

        server.send_pending_channel_opens().await.unwrap();
        let Ok((MiningOwned::UpdateChannel(update), _)) = from_server.try_recv() else {
            panic!("expected the aggregate refresh that ends the re-attach");
        };
        assert_eq!(
            update.nominal_hash_rate, 200.0,
            "both re-attached miners are counted"
        );
        assert!(from_server.is_empty());
        assert!(!server.has_pending_channel_opens());
    }

    /// A holding server with vardiff on whose generation has just ended, leaving `held` miners
    /// held, ids from 1. They had finished setup, so each counts in the aggregate again once its
    /// channel is reopened.
    async fn server_holding_miners(
        aggregated: bool,
        held: DownstreamId,
    ) -> (Sv1Server, Receiver<(MiningOwned, Option<ShareOrigin>)>) {
        let (server, _to_server, from_server) = vardiff_server(aggregated);
        let (_events, events_receiver) = unbounded();
        let mut server = server.with_generation_control(events_receiver, from_server.clone());
        server.config.upstream_loss_hold_secs = 60;
        connect(&server).await;
        for downstream_id in 1..=held {
            register_test_downstream(
                &server,
                downstream_id,
                Some(downstream_id as ChannelId),
                100.0,
                false,
            );
            mark_setup_complete(&server, downstream_id);
        }
        end_generation(&server).await;
        (server, from_server)
    }

    /// [`server_holding_miners`] once the next generation has connected, with the held miners
    /// queued to re-attach.
    async fn reattaching_server(
        aggregated: bool,
        held: DownstreamId,
    ) -> (Sv1Server, Receiver<(MiningOwned, Option<ShareOrigin>)>) {
        let (server, from_server) = server_holding_miners(aggregated, held).await;
        connect(&server).await;
        (server, from_server)
    }

    /// Takes the channel opens the server has sent, returning their request ids.
    fn sent_opens(from_server: &Receiver<(MiningOwned, Option<ShareOrigin>)>) -> Vec<RequestId> {
        let mut requests = Vec::new();
        while let Ok((message, _)) = from_server.try_recv() {
            if let MiningOwned::OpenExtendedMiningChannel(open) = message {
                requests.push(open.request_id);
            }
        }
        requests
    }

    /// Miners that connect while held miners re-attach do not postpone the aggregate refresh
    /// that ends the re-attach.
    #[tokio::test]
    async fn new_connects_do_not_delay_the_end_of_a_reattach() {
        let (server, from_server) = reattaching_server(true, 2).await;
        register_test_downstream(&server, 100, None, 100.0, false);
        server.handle_open_channel_request(100).await.unwrap();
        server.send_pending_channel_opens().await.unwrap();
        let held_requests: Vec<_> = sent_opens(&from_server)
            .into_iter()
            .filter(|request_id| {
                server
                    .request_id_to_downstream_id
                    .get_cloned(request_id)
                    .is_some_and(|downstream_id| downstream_id != 100)
            })
            .collect();
        assert_eq!(held_requests.len(), 2);
        assert!(server.hold.reattaching.load(Ordering::Acquire));

        for request_id in held_requests {
            server.request_id_to_downstream_id.remove(&request_id);
        }
        for downstream_id in 101..104 {
            register_test_downstream(&server, downstream_id, None, 100.0, false);
            server
                .handle_open_channel_request(downstream_id)
                .await
                .unwrap();
        }
        assert!(
            server.request_id_to_downstream_id.len() >= 4,
            "new connects are waiting for their channel"
        );
        let _ = sent_opens(&from_server);

        server.send_pending_channel_opens().await.unwrap();
        assert!(!server.hold.reattaching.load(Ordering::Acquire));
        assert!(matches!(
            from_server.try_recv(),
            Ok((MiningOwned::UpdateChannel(_), _))
        ));
    }

    /// While a re-attach is unfinished the vardiff tick refreshes the aggregate even though no
    /// miner's estimate changed; otherwise it sends nothing.
    #[tokio::test]
    async fn the_vardiff_tick_refreshes_the_aggregate_while_reattaching() {
        let (server, from_server) = reattaching_server(true, 2).await;
        server.send_pending_channel_opens().await.unwrap();
        let _ = sent_opens(&from_server);
        register_test_downstream(&server, 50, Some(50), 100.0, false);
        mark_setup_complete(&server, 50);
        assert!(server.vardiff.is_empty());
        assert!(server.hold.reattaching.load(Ordering::Acquire));

        server.handle_vardiff_updates().await.unwrap();
        let Ok((MiningOwned::UpdateChannel(update), _)) = from_server.try_recv() else {
            panic!("expected the aggregate refresh");
        };
        assert_eq!(
            update.nominal_hash_rate, 100.0,
            "miner 50 is the only open one"
        );
        assert!(from_server.is_empty());

        server.hold.reattaching.store(false, Ordering::Release);
        server.handle_vardiff_updates().await.unwrap();
        assert!(from_server.is_empty());
    }

    /// Queues the setup of miner `downstream_id` while there is no upstream generation.
    async fn queue_setup_while_disconnected(server: &Sv1Server, downstream_id: DownstreamId) {
        register_test_downstream(server, downstream_id, None, 100.0, false);
        server
            .sv1_server_io
            .downstream_to_sv1_server_sender
            .send((
                downstream_id,
                json_rpc::Message::StandardRequest(json_rpc::StandardRequest {
                    id: 1,
                    method: "mining.subscribe".to_string(),
                    params: serde_json::json!([]),
                }),
            ))
            .await
            .unwrap();
        server.handle_downstream_message().await.unwrap();
    }

    /// The opens sent from the pending queue are capped, in held and walk-connected miners alike,
    /// the miners behind the cap are sent as earlier opens are answered, and the open of a miner
    /// that connects afterwards is neither counted nor delayed.
    #[tokio::test]
    async fn held_miners_reopen_at_most_the_cap_at_a_time() {
        let held = MAX_CHANNEL_OPENS_IN_FLIGHT + 44;
        let (server, from_server) = server_holding_miners(false, held as DownstreamId).await;
        let walk_miner = 20_000;
        queue_setup_while_disconnected(&server, walk_miner).await;
        connect(&server).await;

        server.send_pending_channel_opens().await.unwrap();
        let mut outstanding = sent_opens(&from_server);
        assert_eq!(outstanding.len(), MAX_CHANNEL_OPENS_IN_FLIGHT);
        assert_eq!(
            server
                .request_id_to_downstream_id
                .get_cloned(&outstanding[0]),
            Some(walk_miner),
            "the miner that connected during the walk goes first"
        );
        server.send_pending_channel_opens().await.unwrap();
        assert!(sent_opens(&from_server).is_empty(), "nothing is answered");

        let new_miner = 10_000;
        register_test_downstream(&server, new_miner, None, 100.0, false);
        server.handle_open_channel_request(new_miner).await.unwrap();
        assert_eq!(sent_opens(&from_server).len(), 1);
        server.send_pending_channel_opens().await.unwrap();
        assert!(sent_opens(&from_server).is_empty());

        let answered: Vec<_> = outstanding.drain(..10).collect();
        for request_id in answered {
            server.request_id_to_downstream_id.remove(&request_id);
        }
        server.send_pending_channel_opens().await.unwrap();
        let sent = sent_opens(&from_server);
        assert_eq!(sent.len(), 10);
        outstanding.extend(sent);

        for request_id in outstanding.drain(..) {
            server.request_id_to_downstream_id.remove(&request_id);
        }
        server.send_pending_channel_opens().await.unwrap();
        assert_eq!(
            sent_opens(&from_server).len(),
            held + 1 - MAX_CHANNEL_OPENS_IN_FLIGHT - 10
        );
    }

    /// With the hold off, the miners that reconnected during the walk are the pending queue. The
    /// cap bounds their opens too, and they re-open as earlier opens are answered.
    #[tokio::test]
    async fn miners_that_connected_during_the_walk_reopen_at_most_the_cap_at_a_time() {
        let (server, _to_server, from_server) = vardiff_server(false);
        let (_events, events_receiver) = unbounded();
        let server = server.with_generation_control(events_receiver, from_server.clone());
        assert!(server.config.upstream_loss_hold().is_none());
        connect(&server).await;
        end_generation(&server).await;
        let walk_miners = MAX_CHANNEL_OPENS_IN_FLIGHT + 44;
        for downstream_id in 1..=walk_miners as DownstreamId {
            queue_setup_while_disconnected(&server, downstream_id).await;
        }
        connect(&server).await;

        server.send_pending_channel_opens().await.unwrap();
        let mut outstanding = sent_opens(&from_server);
        assert_eq!(outstanding.len(), MAX_CHANNEL_OPENS_IN_FLIGHT);
        server.send_pending_channel_opens().await.unwrap();
        assert!(sent_opens(&from_server).is_empty(), "nothing is answered");

        let answered: Vec<_> = outstanding.drain(..10).collect();
        for request_id in answered {
            server.request_id_to_downstream_id.remove(&request_id);
        }
        server.send_pending_channel_opens().await.unwrap();
        let sent = sent_opens(&from_server);
        assert_eq!(sent.len(), 10);
        outstanding.extend(sent);

        for request_id in outstanding.drain(..) {
            server.request_id_to_downstream_id.remove(&request_id);
        }
        server.send_pending_channel_opens().await.unwrap();
        assert_eq!(
            sent_opens(&from_server).len(),
            walk_miners - MAX_CHANNEL_OPENS_IN_FLIGHT - 10
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_drain_while_holding_ends_the_hold() {
        let (server, _to_server, _from_server, _events) = holding_server(false);
        connect(&server).await;
        let _miner = ready_miner_with_job(&server, 9, "job");
        end_generation(&server).await;
        assert!(server.is_holding());
        let server = Arc::new(server);

        let drain = tokio::spawn({
            let server = server.clone();
            async move { server.drain_downstreams(Duration::from_secs(10)).await }
        });
        tokio::time::sleep(Duration::from_secs(11)).await;
        assert!(
            server.downstreams.get_cloned(&7).unwrap().is_disconnected(),
            "held miners are drained like any other"
        );
        server.downstreams.clear();
        tokio::time::timeout(Duration::from_secs(1), drain)
            .await
            .expect("drain should finish once the miners are gone")
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_release_asks_held_miners_to_reconnect() {
        let (server, _to_server, _from_server, _events) = holding_server(false);
        connect(&server).await;
        let (_events, wire) = ready_miner_with_job(&server, 9, "job");
        end_generation(&server).await;

        let follow_up = server
            .handle_generation_event(GenerationEvent::Released)
            .await
            .unwrap();
        assert!(matches!(follow_up, GenerationFollowUp::Release));
        assert!(!server.is_holding());

        let server = Arc::new(server);
        let drain = tokio::spawn({
            let server = server.clone();
            async move { server.drain_downstreams_with(Duration::ZERO, true).await }
        });
        let json_rpc::Message::Notification(reconnect) = wire.recv().await.unwrap() else {
            panic!("expected client.reconnect");
        };
        assert_eq!(reconnect.method, "client.reconnect");
        server.downstreams.clear();
        drain.await.unwrap();
    }

    #[cfg(feature = "monitoring")]
    #[tokio::test]
    async fn share_outcomes_are_counted_per_miner_and_since_start() {
        use stratum_apps::monitoring::{Sv1ClientsMonitoring, Sv1ShareCounts};

        let (server, _to_server, _from_server) = server_with_channels(true);
        let (_events, wire) =
            register_test_downstream_with_sv1_receiver(&server, 7, Some(9), 100.0, false);
        server
            .downstreams
            .with(&7, |downstream| {
                downstream
                    .downstream_data
                    .with(|data| {
                        data.session_state = Sv1SessionState::Ready;
                        data.sv1_username = "worker".to_string();
                        data.extranonce1 = vec![1, 2, 3, 4].try_into().unwrap();
                        data.extranonce2_len = 16;
                        // Any hash meets it.
                        data.target = Target::from_le_bytes([0xff; 32]);
                        data.version_rolling_mask = None;
                    })
                    .unwrap()
            })
            .unwrap();
        with_test_jobs(&server, AGGREGATED_CHANNEL_ID, |jobs| {
            let job = test_sv1_notify("1", false);
            jobs.activate("1".to_string(), StoredSv1Job::upstream(job), false);
        });
        advertise_job(&server, 7, &wire, test_sv1_notify("1", false), None).await;
        let submit = |id: u32, worker: &str, job: &str| {
            serde_json::from_str::<json_rpc::Message>(&format!(
                r#"{{"id":{id},"method":"mining.submit","params":["{worker}","{job}","00000000000000000000000000000000","00000001","00000000"]}}"#
            ))
            .unwrap()
        };
        for message in [
            submit(1, "worker", "1"),
            // The same share again.
            submit(2, "worker", "1"),
            submit(3, "worker", "2"),
            // Rejected by sv1_api before the server sees it.
            submit(4, "someone-else", "1"),
            // Answered `true` too, but not a share.
            serde_json::from_str(r#"{"id":5,"method":"mining.extranonce.subscribe","params":[]}"#)
                .unwrap(),
        ] {
            receive_request(&server, message).await.unwrap();
            wire.recv().await.unwrap();
        }

        let expected = Sv1ShareCounts {
            accepted: 1,
            rejected_duplicate: 1,
            rejected_job_not_found: 1,
            rejected_unauthorized_worker: 1,
            ..Default::default()
        };
        assert_eq!(server.get_sv1_client_by_id(7).unwrap().shares, expected);
        assert_eq!(server.get_sv1_share_totals(), expected);

        // The totals outlive the miner.
        server.handle_downstream_disconnect(7).await.unwrap();
        assert!(server.get_sv1_client_by_id(7).is_none());
        assert_eq!(server.get_sv1_share_totals(), expected);
    }
}
