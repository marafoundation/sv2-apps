use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize},
    },
};
use stratum_apps::stratum_core::{
    mining_sv2::SetTargetOwned,
    parsers_sv2::{MiningOwned, TemplateDistributionOwned},
};

use async_channel::{Receiver, Sender, unbounded};
use core::sync::atomic::Ordering;
use stratum_apps::{
    bitcoin_core_sv2::CancellationToken,
    channel_utils::ReceiverCleanup,
    coinbase_output_constraints::coinbase_output_constraints_message_with_offset,
    config_helpers::CoinbaseRewardScript,
    key_utils::{Secp256k1PublicKey, Secp256k1SecretKey},
    network_helpers::accept_noise_connection,
    payout::AllowedPayoutModes,
    stratum_core::{
        bitcoin::{Amount, Network, TxOut},
        channels_sv2::{
            Vardiff, VardiffState,
            extranonce_manager::{ExtranonceAllocator, bytes_needed},
            server::{
                error::GroupChannelError, extended::ExtendedChannel, group::GroupChannel,
                standard::StandardChannel,
            },
            vardiff::error::VardiffError,
        },
        handlers_sv2::{
            HandleMiningMessagesFromClientOwnedAsync,
            HandleTemplateDistributionMessagesFromServerOwnedAsync,
        },
        parsers_sv2::Tlv,
        template_distribution_sv2::{NewTemplateOwned, SetNewPrevHashOwned},
    },
    sync::{SharedLock, SharedMap},
    task_manager::TaskManager,
    utils::types::{ChannelId, DownstreamId, SharesPerMinute, VardiffKey},
};
use tokio::{net::TcpListener, select};
use tracing::{debug, error, info, warn};

use jd_server_sv2::job_declarator::JobDeclarator;

use crate::{
    config::PoolConfig,
    downstream::Downstream,
    error::{self, Action, LoopControl, PoolError, PoolErrorKind, PoolResult},
    utils::{DownstreamMessage, clamp_nominal_hash_rate},
};

mod mining_message_handler;
#[cfg(test)]
mod nominal_hash_rate_floor_tests;
mod template_distribution_message_handler;
#[cfg(test)]
mod template_not_ready_tests;

// Size of the static identifier for this pool server, placed at the start of the pool's
// extranonce allocation. One byte covers up to 256 distinct pool servers.
const POOL_SERVER_BYTES: u8 = 1;
// Maximum number of concurrent channels the pool can allocate. Determines
// [`POOL_LOCAL_PREFIX_BYTES`] via [`bytes_needed`]. The internal allocation
// bitmap uses `POOL_MAX_CHANNELS / 8` bytes of RAM.
const POOL_MAX_CHANNELS: u32 = 16_777_216;
// Bytes consumed by the per-channel `local_index`. Derived from
// [`POOL_MAX_CHANNELS`] so the two stay in sync.
const POOL_LOCAL_PREFIX_BYTES: u8 = bytes_needed(POOL_MAX_CHANNELS);
const POOL_ALLOCATION_BYTES: u8 = POOL_SERVER_BYTES + POOL_LOCAL_PREFIX_BYTES;
const CLIENT_SEARCH_SPACE_BYTES: u8 = 16;
pub const FULL_EXTRANONCE_SIZE: u8 = POOL_ALLOCATION_BYTES + CLIENT_SEARCH_SPACE_BYTES;

#[derive(Clone)]
pub struct ChannelManagerIo {
    tp_sender: Sender<TemplateDistributionOwned>,
    tp_receiver: Receiver<TemplateDistributionOwned>,
    downstream_sender: SharedMap<DownstreamId, Sender<DownstreamMessage>>,
    downstream_receiver: Receiver<(usize, MiningOwned, Option<Vec<Tlv>>)>,
}

impl ChannelManagerIo {
    fn close(&self) {
        self.tp_sender.close();
        self.tp_receiver.close_and_drain();
        self.downstream_receiver.close_and_drain();
        self.downstream_sender.for_each(|_, sender| sender.close());
        self.downstream_sender.clear();
    }
}

/// Contains all the state of mutable and immutable data required
/// by channel manager to process its task along with channels
/// to perform message traversal.
#[derive(Clone)]
pub struct ChannelManager {
    // Mapping of `downstream_id` -> `Downstream` object,
    // used by the channel manager to locate and interact with downstream clients.
    pub(crate) downstreams: SharedMap<DownstreamId, Downstream>,
    // Unified extranonce prefix allocator, shared by standard and extended
    // downstream channels. The allocated [`ExtranoncePrefix`] is stored on the
    // channel itself, so dropping the channel automatically releases the slot.
    pub(crate) extranonce_allocator: SharedLock<ExtranonceAllocator>,
    // Factory that assigns a unique ID to each new downstream connection.
    downstream_id_factory: Arc<AtomicUsize>,
    // Mapping of `(downstream_id, channel_id)` -> vardiff controller.
    // Each entry manages variable difficulty for a specific downstream channel.
    pub(crate) vardiff: SharedMap<VardiffKey, VardiffState>,
    // Coinbase outputs.
    pub(crate) coinbase_outputs: Vec<u8>,
    // Last new prevhash.
    pub(crate) last_new_prev_hash: SharedLock<Option<SetNewPrevHashOwned>>,
    // Last future template.
    pub(crate) last_future_template: SharedLock<Option<NewTemplateOwned>>,
    channel_manager_io: ChannelManagerIo,
    pool_tag_string: String,
    share_batch_size: usize,
    shares_per_minute: SharesPerMinute,
    /// Floor for a channel's declared nominal hashrate; `0.0` disables it.
    min_channel_nominal_hash_rate: f32,
    /// Past jobs retained per channel; `None` uses the `channels_sv2` default.
    max_past_jobs: Option<usize>,
    pub(crate) coinbase_reward_script: CoinbaseRewardScript,
    /// Chain the template provider is on, for rendering payout scripts as addresses in
    /// monitoring. `None` when the template provider config does not name it (Sv2Tp).
    #[cfg_attr(not(feature = "monitoring"), allow(dead_code))]
    pub(crate) network: Option<Network>,
    /// Which payout modes a channel's `user_identity` may select.
    payout_modes: AllowedPayoutModes,
    /// Protocol extensions that the pool supports (will accept if requested by clients).
    supported_extensions: Vec<u16>,
    /// Protocol extensions that the pool requires (clients must support these).
    required_extensions: Vec<u16>,
    /// Embedded Job Declaration engine (present when `[jds]` config is set).
    job_declarator: Option<JobDeclarator>,
}

#[cfg_attr(not(test), hotpath::measure_all)]
impl ChannelManager {
    fn handle_error_action(
        &self,
        context: &str,
        e: &PoolError<error::ChannelManager>,
        cancellation_token: &CancellationToken,
    ) -> LoopControl {
        if cancellation_token.is_cancelled() {
            debug!(
                error_kind = ?e.kind,
                "{context} returned an error after shutdown was requested"
            );
            return LoopControl::Continue;
        }
        match e.action {
            Action::Log => {
                warn!(error_kind = ?e.kind, "{context} returned a log-only error");
                LoopControl::Continue
            }
            Action::Disconnect(downstream_id) => {
                warn!(
                    downstream_id,
                    error_kind = %e.kind,
                    "{context} requested downstream disconnect"
                );
                self.remove_downstream(downstream_id);
                LoopControl::Continue
            }
            Action::Shutdown => {
                warn!(error_kind = ?e.kind, "{context} requested shutdown");
                cancellation_token.cancel();
                LoopControl::Break
            }
        }
    }

    /// Constructor method used to instantiate the ChannelManager
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        config: PoolConfig,
        tp_sender: Sender<TemplateDistributionOwned>,
        tp_receiver: Receiver<TemplateDistributionOwned>,
        downstream_receiver: Receiver<(DownstreamId, MiningOwned, Option<Vec<Tlv>>)>,
        coinbase_outputs: Vec<u8>,
        job_declarator: Option<JobDeclarator>,
    ) -> PoolResult<Self, error::ChannelManager> {
        // Simulating a scenario where there are multiple mining servers,
        // `server_id` is used as `local_prefix_bytes` so each pool instance
        // allocates extranonce prefixes in its own distinct namespace.
        let local_prefix_bytes = config.server_id().to_be_bytes().to_vec();

        let extranonce_allocator =
            ExtranonceAllocator::new(local_prefix_bytes, FULL_EXTRANONCE_SIZE, POOL_MAX_CHANNELS)
                .map_err(PoolError::shutdown)?;

        let channel_manager_io = ChannelManagerIo {
            tp_sender,
            tp_receiver,
            downstream_sender: SharedMap::new(),
            downstream_receiver,
        };

        // Record the cap actually in force. When unset it comes from the `channels_sv2`
        // default, so it appears nowhere in this application's own config and is
        // otherwise not recoverable from a running pool.
        match config.max_past_jobs() {
            Some(n) if n > 0 => info!(max_past_jobs = n, "past-jobs retention cap configured"),
            _ => info!("past-jobs retention cap: using channels_sv2 default"),
        }
        info!(payout_modes = ?config.payout_modes(), "user_identity payout modes accepted");
        if config.min_channel_nominal_hash_rate() > 0.0 {
            info!(
                min_channel_nominal_hash_rate = config.min_channel_nominal_hash_rate(),
                "channel nominal hashrate floor configured"
            );
        }

        let channel_manager = ChannelManager {
            downstreams: SharedMap::new(),
            extranonce_allocator: SharedLock::new(extranonce_allocator),
            downstream_id_factory: Arc::new(AtomicUsize::new(1)),
            vardiff: SharedMap::new(),
            coinbase_outputs,
            last_future_template: SharedLock::new(None),
            last_new_prev_hash: SharedLock::new(None),
            channel_manager_io,
            share_batch_size: config.share_batch_size(),
            shares_per_minute: config.shares_per_minute(),
            min_channel_nominal_hash_rate: config.min_channel_nominal_hash_rate(),
            max_past_jobs: config.max_past_jobs(),
            pool_tag_string: config.pool_signature().to_string(),
            coinbase_reward_script: config.coinbase_reward_script().clone(),
            network: config.template_provider_type().network(),
            payout_modes: config.payout_modes(),
            supported_extensions: config.supported_extensions().to_vec(),
            required_extensions: config.required_extensions().to_vec(),
            job_declarator,
        };

        Ok(channel_manager)
    }

    // A new channel is built from the cached future template and activated with the cached
    // prev-hash, so it can only be set up once the prev-hash names that template. Between a
    // future `NewTemplate` and its `SetNewPrevHash` the two disagree, and a channel opened then
    // would fail to activate; the open is refused instead and the miner can retry.
    #[allow(clippy::result_large_err)]
    fn template_not_ready(&self) -> PoolResult<bool, error::ChannelManager> {
        let future_template_id = self
            .last_future_template
            .with(|template| template.as_ref().map(|t| t.template_id))
            .map_err(PoolError::shutdown)?;
        let prev_hash_template_id = self
            .last_new_prev_hash
            .with(|prev_hash| prev_hash.as_ref().map(|p| p.template_id))
            .map_err(PoolError::shutdown)?;
        Ok(match (future_template_id, prev_hash_template_id) {
            (Some(template), Some(prev_hash)) => template != prev_hash,
            _ => false,
        })
    }

    // Whether the template handler distributed a future template that `downstream` did not get,
    // because the downstream was not registered yet. `bootstrapped_from` is the template its
    // group channel was bootstrapped from. To be called once the downstream is registered: the
    // template handler caches a template before distributing it, so a template cached later is
    // distributed to the downstream as well, and a missed one is always reported.
    //
    // It can also report a downstream that would still have got the template: the handler
    // distributes shard by shard, so it may not have reached the downstream's shard yet, and a
    // future template followed by its prev-hash and a non-future template can all be handled in
    // between. The window is microseconds and the cost one reconnect.
    fn missed_future_template(
        &self,
        downstream: &Downstream,
        bootstrapped_from: Option<u64>,
    ) -> bool {
        let latest = match self
            .last_future_template
            .with(|template| template.as_ref().map(|t| t.template_id))
        {
            Ok(Some(latest)) => latest,
            Ok(None) => return false,
            Err(e) => {
                error!(error = ?e, "Failed to read the cached future template");
                return true;
            }
        };
        if bootstrapped_from == Some(latest) {
            return false;
        }
        // The template reached the group channel if it holds its future job, or already its
        // active job when the template's prev-hash was handled too.
        match downstream.group_channel.with(|group| {
            group.get_future_job_id_from_template_id(latest).is_none()
                && group
                    .get_active_job()
                    .and_then(|job| job.get_origin().template_id())
                    != Some(latest)
        }) {
            Ok(missed) => missed,
            Err(e) => {
                error!(error = ?e, "Failed to read a downstream's group channel");
                true
            }
        }
    }

    // The nominal hashrate a channel is opened or updated with: the declared rate, raised to
    // the configured floor. Logs once per call when the floor applies.
    fn effective_nominal_hash_rate(
        &self,
        downstream_id: DownstreamId,
        channel_id: ChannelId,
        declared: f32,
    ) -> f32 {
        let effective = clamp_nominal_hash_rate(declared, self.min_channel_nominal_hash_rate);
        if effective.to_bits() != declared.to_bits() {
            debug!(
                downstream_id,
                channel_id,
                declared_hash_rate = declared,
                min_channel_nominal_hash_rate = self.min_channel_nominal_hash_rate,
                "declared nominal hashrate is below the pool floor; using the floor"
            );
        }
        effective
    }

    // Vardiff state for a new channel. The floor is also vardiff's minimum hashrate, so the
    // periodic adjustment can never take a channel's nominal hashrate below it.
    fn new_channel_vardiff(&self) -> Result<VardiffState, VardiffError> {
        if self.min_channel_nominal_hash_rate > 0.0 {
            VardiffState::new_with_min(self.min_channel_nominal_hash_rate)
        } else {
            VardiffState::new()
        }
    }

    // Bootstraps the group channel of a new downstream from the cached template and prev-hash.
    //
    // Returns a disconnect error if the two do not belong together yet (between a future
    // `NewTemplate` and its `SetNewPrevHash`), which only concerns the connecting downstream, and
    // a shutdown error for any other failure.
    //
    // To be called before calling Downstream::new.
    #[allow(clippy::result_large_err)]
    fn bootstrap_group_channel(
        &self,
        channel_id: ChannelId,
        downstream_id: DownstreamId,
    ) -> PoolResult<GroupChannel, error::ChannelManager> {
        let last_future_template = self
            .last_future_template
            .get()
            .map_err(PoolError::shutdown)?
            .expect("No future template found after readiness check");

        let last_set_new_prev_hash = self
            .last_new_prev_hash
            .get()
            .map_err(PoolError::shutdown)?
            .expect("No new prevhash found after readiness check");

        let mut group_channel = GroupChannel::new_for_pool(
            channel_id,
            FULL_EXTRANONCE_SIZE as usize,
            // the extended channels importing the group's jobs are opened with rolling allowed
            true,
            self.pool_tag_string.clone(),
        )
        .map_err(PoolError::shutdown)?;

        let coinbase_output = TxOut {
            value: Amount::from_sat(last_future_template.coinbase_tx_value_remaining),
            script_pubkey: self.coinbase_reward_script.script_pubkey(),
        };

        group_channel
            .on_new_template(last_future_template, vec![coinbase_output])
            .map_err(PoolError::shutdown)?;

        group_channel
            .on_set_new_prev_hash(last_set_new_prev_hash)
            .map_err(|e| match e {
                // the cached prev-hash does not belong to the cached template yet
                GroupChannelError::TemplateIdNotFound => PoolError::disconnect(e, downstream_id),
                _ => PoolError::shutdown(e),
            })?;

        Ok(group_channel)
    }

    /// Starts the downstream server, and accepts new connection request.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_downstream_server(
        self,
        authority_public_key: Secp256k1PublicKey,
        authority_secret_key: Secp256k1SecretKey,
        cert_validity_sec: u64,
        listening_address: SocketAddr,
        task_manager: Arc<TaskManager>,
        cancellation_token: CancellationToken,
        channel_manager_sender: Sender<(DownstreamId, MiningOwned, Option<Vec<Tlv>>)>,
    ) -> PoolResult<(), error::ChannelManager> {
        // todo: let start_downstream_server accept Arc, instead of clone.
        let this = Arc::new(self);

        // Bind before spawning, so that a bind failure is a startup failure the caller can
        // propagate. Everything after this point (waiting for the first template, then accepting)
        // runs in a background task, so bootstrap is never held hostage by the Template Provider.
        info!("Starting downstream server at {listening_address}");
        let server = TcpListener::bind(listening_address)
            .await
            .map_err(|e| {
                error!(error = ?e, "Failed to bind downstream server at {listening_address}");
                e
            })
            .map_err(PoolError::shutdown)?;

        let task_manager_clone = task_manager.clone();
        let cancellation_token_clone = cancellation_token.clone();
        task_manager.spawn(async move {
            // Wait for initial template and prevhash before accepting connections
            let ready = loop {
                let has_required_data = match (
                    this.last_future_template.with(|template| template.is_some()),
                    this.last_new_prev_hash.with(|prevhash| prevhash.is_some()),
                ) {
                    (Ok(has_template), Ok(has_prev_hash)) => has_template && has_prev_hash,
                    _ => {
                        error!("Channel Manager: shared state poisoned while waiting for templates");
                        cancellation_token_clone.cancel();
                        break false;
                    }
                };

                if has_required_data {
                    info!("Required template data received, ready to accept connections");
                    break true;
                }

                warn!("Waiting for initial template and prevhash from Template Provider...");
                warn!("Is the Bitcoin node undergoing IBD?");
                select! {
                    biased;
                    _ = cancellation_token_clone.cancelled() => {
                        info!("Channel Manager: received shutdown while waiting for templates");
                        break false;
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                }
            };

            if !ready {
                return;
            }

            loop {
                select! {
                    biased;
                    _ = cancellation_token_clone.cancelled() => {
                        info!("Channel Manager: received shutdown signal");
                        break;
                    }
                    res = server.accept() => {
                        match res {
                            Ok((stream, socket_address)) => {
                                info!(%socket_address, "New downstream connection");

                                let this = Arc::clone(&this);
                                let cancellation_token_inner = cancellation_token_clone.clone();
                                let channel_manager_sender_inner = channel_manager_sender.clone();
                                let task_manager_inner = task_manager_clone.clone();

                                task_manager_clone.spawn(async move {
                                    let cancellation_token_clone = cancellation_token_inner.clone();
                                    let noise_stream = tokio::select! {
                                        biased;
                                        _ = cancellation_token_inner.cancelled() => {
                                            info!("Shutdown received during handshake, dropping connection");
                                            return;
                                        }
                                        result = accept_noise_connection(stream, authority_public_key, authority_secret_key, cert_validity_sec) => {
                                            match result {
                                                Ok(r) => r,
                                                Err(e) => {
                                                    error!(error = ?e, "Noise handshake failed");
                                                    return;
                                                }
                                            }
                                        }
                                    };

                                    let downstream_id = this
                                        .downstream_id_factory
                                        .fetch_add(1, Ordering::SeqCst);

                                    let channel_id_factory = AtomicU32::new(1);
                                    let group_channel_id = channel_id_factory.fetch_add(1, Ordering::SeqCst);

                                    let group_channel = match this
                                        .bootstrap_group_channel(group_channel_id, downstream_id)
                                    {
                                        Ok(group_channel) => group_channel,
                                        Err(e) => {
                                            if matches!(e.action, Action::Shutdown) {
                                                error!(downstream_id, error = ?e, "Failed to bootstrap group channel");
                                            }
                                            // Returning drops the connection, which is not
                                            // registered yet.
                                            _ = this.handle_error_action(
                                                "ChannelManager::bootstrap_group_channel",
                                                &e,
                                                &cancellation_token_clone,
                                            );
                                            return;
                                        }
                                    };

                                    // Read before the downstream is registered, while only this task sees it.
                                    let bootstrapped_from = group_channel
                                        .get_active_job()
                                        .and_then(|job| job.get_origin().template_id());

                                    let (channel_manager_sender, channel_manager_receiver) = unbounded();

                                    let downstream = Downstream::new(
                                        downstream_id,
                                        channel_id_factory,
                                        group_channel,
                                        channel_manager_sender_inner,
                                        channel_manager_receiver,
                                        noise_stream,
                                        cancellation_token_inner.clone(),
                                        task_manager_inner.clone(),
                                        this.supported_extensions.clone(),
                                        this.required_extensions.clone(),
                                    );

                                    this.channel_manager_io
                                        .downstream_sender
                                        .insert(downstream_id, channel_manager_sender);

                                    this.downstreams.insert(downstream_id, downstream.clone());

                                    // Template distribution only reaches registered downstreams.
                                    if this.missed_future_template(&downstream, bootstrapped_from) {
                                        warn!(
                                            downstream_id,
                                            "Disconnecting downstream: a future template arrived while it was being set up"
                                        );
                                        this.remove_downstream(downstream_id);
                                        downstream.close();
                                        return;
                                    }

                                    downstream
                                        .start(
                                            cancellation_token_inner,
                                            task_manager_inner,
                                            move |downstream_id| this.remove_downstream(downstream_id)
                                        )
                                        .await;
                                });
                                }

                                Err(e) => {
                                    error!(error = ?e, "Failed to accept new downstream connection");
                                    // accept() fails without consuming the pending connection when descriptors or
                                    // socket buffers run out, so the listener stays readable and an immediate retry
                                    // fails again. Pace the retries so the loop neither spins nor floods the log.
                                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                                }
                            }
                    }
                }
            }
            info!("Downstream server: Unified loop break");
        });
        Ok(())
    }

    /// The central orchestrator of the Channel Manager.  
    ///  
    /// Responsible for receiving messages from all subsystems, processing them,  
    /// and either forwarding them to the appropriate subsystem or updating  
    /// the internal state of the Channel Manager as needed.
    pub async fn start(
        self,
        cancellation_token: CancellationToken,
        task_manager: Arc<TaskManager>,
        coinbase_outputs: Vec<TxOut>,
    ) -> PoolResult<(), error::ChannelManager> {
        self.coinbase_output_constraints(coinbase_outputs).await?;

        task_manager.spawn(async move {
            let cm = self.clone();
            let vardiff_future = self.run_vardiff_loop();
            tokio::pin!(vardiff_future);
            loop {
                let mut cm_template = cm.clone();
                let mut cm_downstreams = cm.clone();
                tokio::select! {
                    biased;
                    _ = cancellation_token.cancelled() => {
                        info!("Channel Manager: received shutdown signal");
                        break;
                    }
                    res = &mut vardiff_future => {
                        info!("Vardiff loop completed with: {res:?}");
                    }
                    res = cm_template.handle_template_provider_message() => {
                        if let Err(e) = res {
                            error!(error = ?e, "Error handling Template Receiver message");
                            if let LoopControl::Break = cm.handle_error_action(
                                "ChannelManager::handle_template_provider_message",
                                &e,
                                &cancellation_token,
                            ) {
                                break;
                            }
                        }
                    }
                    res = cm_downstreams.handle_downstream_mining_message() => {
                        if let Err(e) = res {
                            error!(error = ?e, "Error handling Downstreams message");
                            if let LoopControl::Break = cm.handle_error_action(
                                "ChannelManager::handle_downstream_mining_message",
                                &e,
                                &cancellation_token,
                            ) {
                                break;
                            }
                        }
                    }
                }
            }
            self.channel_manager_io.close();
        });
        Ok(())
    }

    // Removes a Downstream entry from the ChannelManager’s state.
    //
    // Given a `downstream_id`, this method:
    // 1. Removes the corresponding Downstream from the `downstream` map.
    // 2. Removes the channels of the corresponding Downstream from `vardiff` map.
    pub fn remove_downstream(&self, downstream_id: DownstreamId) {
        self.downstreams.remove(&downstream_id);
        self.vardiff
            .retain(|key, _| key.downstream_id != downstream_id);
        self.channel_manager_io
            .downstream_sender
            .remove(&downstream_id);
    }

    // Handles messages received from the TP subsystem.
    //
    // This method listens for incoming frames on the `tp_receiver` channel.
    // - If the frame contains a TemplateDistribution message, it forwards it to the template
    //   distribution message handler.
    // - If the frame contains any unsupported message type, an error is returned.
    async fn handle_template_provider_message(&mut self) -> PoolResult<(), error::ChannelManager> {
        if let Ok(message) = self.channel_manager_io.tp_receiver.recv().await {
            self.handle_template_distribution_message_from_server(None, message, None)
                .await?;
        }
        Ok(())
    }

    async fn handle_downstream_mining_message(&mut self) -> PoolResult<(), error::ChannelManager> {
        if let Ok((downstream_id, message, tlv_fields)) =
            self.channel_manager_io.downstream_receiver.recv().await
        {
            let tlv_slice = tlv_fields.as_deref();
            self.handle_mining_message_from_client(Some(downstream_id), message, tlv_slice)
                .await?;
        }

        Ok(())
    }

    // Whether vardiff only pushed the channel back onto the configured floor it already sits
    // on. A channel whose real rate is below the floor hits this on every tick, and there is
    // nothing to tell the downstream: the target would not change. Never true without a floor.
    fn is_clamped_to_current_floor(
        new_hashrate: f32,
        current_hashrate: f32,
        min_channel_nominal_hash_rate: f32,
    ) -> bool {
        min_channel_nominal_hash_rate > 0.0 && new_hashrate == current_hashrate
    }

    // Runs the vardiff on extended channel.
    fn run_vardiff_on_extended_channel(
        downstream_id: DownstreamId,
        channel_id: ChannelId,
        channel_state: &mut ExtendedChannel,
        vardiff_state: &mut VardiffState,
        min_channel_nominal_hash_rate: f32,
        updates: &mut Vec<RouteMessageTo>,
    ) {
        let (hashrate, target, shares_per_minute) = (
            channel_state.get_nominal_hashrate(),
            channel_state.get_target(),
            channel_state.get_shares_per_minute(),
        );

        let Ok(new_hashrate_opt) = vardiff_state.try_vardiff(hashrate, target, shares_per_minute)
        else {
            debug!("Vardiff computation failed for extended channel {channel_id}");
            return;
        };

        let Some(new_hashrate) = new_hashrate_opt else {
            channel_state.set_stable_hashrate(true);
            return;
        };

        if Self::is_clamped_to_current_floor(new_hashrate, hashrate, min_channel_nominal_hash_rate)
        {
            return;
        }

        channel_state.set_stable_hashrate(false);

        match channel_state.update_channel(new_hashrate, None) {
            Ok(()) => {
                let updated_target = channel_state.get_target();
                updates.push(
                    (
                        downstream_id,
                        MiningOwned::SetTarget(SetTargetOwned {
                            channel_id,
                            target: updated_target.to_le_bytes().into(),
                        }),
                    )
                        .into(),
                );
                debug!("Updated target for extended channel_id={channel_id} to {updated_target:?}",);
            }
            Err(e) => warn!(
                "Failed to update extended channel channel_id={channel_id} during vardiff {e:?}"
            ),
        }
    }

    // Runs the vardiff on the standard channel.
    fn run_vardiff_on_standard_channel(
        downstream_id: DownstreamId,
        channel_id: ChannelId,
        channel: &mut StandardChannel,
        vardiff_state: &mut VardiffState,
        min_channel_nominal_hash_rate: f32,
        updates: &mut Vec<RouteMessageTo>,
    ) {
        let hashrate = channel.get_nominal_hashrate();
        let target = channel.get_target();
        let shares_per_minute = channel.get_shares_per_minute();

        let Ok(new_hashrate_opt) = vardiff_state.try_vardiff(hashrate, target, shares_per_minute)
        else {
            debug!("Vardiff computation failed for standard channel {channel_id}");
            return;
        };

        let Some(new_hashrate) = new_hashrate_opt else {
            channel.set_stable_hashrate(true);
            return;
        };

        if Self::is_clamped_to_current_floor(new_hashrate, hashrate, min_channel_nominal_hash_rate)
        {
            return;
        }

        channel.set_stable_hashrate(false);
        match channel.update_channel(new_hashrate, None) {
            Ok(()) => {
                let updated_target = channel.get_target();
                updates.push(
                    (
                        downstream_id,
                        MiningOwned::SetTarget(SetTargetOwned {
                            channel_id,
                            target: updated_target.to_le_bytes().into(),
                        }),
                    )
                        .into(),
                );
                debug!(
                    "Updated target for standard channel channel_id={channel_id} to {updated_target:?}"
                );
            }
            Err(e) => warn!(
                "Failed to update standard channel channel_id={channel_id} during vardiff {e:?}"
            ),
        }
    }

    // Periodic vardiff task loop.
    //
    // # Purpose
    // - Executes the vardiff cycle every 60 seconds for all downstreams.
    // - Delegates to [`Self::run_vardiff`] on each tick.
    async fn run_vardiff_loop(&self) -> PoolResult<(), error::ChannelManager> {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            ticker.tick().await;
            info!("Starting vardiff loop for downstreams");

            if let Err(e) = self.run_vardiff().await {
                error!(error = ?e, "Vardiff iteration failed");
            }
        }
    }

    // Runs vardiff across **all channels** and generates updates.
    //
    // # Purpose
    // - Iterates through all downstream channels (both standard and extended).
    // - Runs vardiff for each channel and collects the resulting updates.
    // - Propagates difficulty changes to downstreams and also sends an `UpdateChannel` message
    //   upstream if applicable.
    async fn run_vardiff(&self) -> PoolResult<(), error::ChannelManager> {
        let mut messages: Vec<RouteMessageTo> = vec![];
        for vardiff_key in self.vardiff.keys() {
            let downstream_id = vardiff_key.downstream_id;
            let channel_id = vardiff_key.channel_id;
            if self
                .downstreams
                .with(&downstream_id, |downstream| {
                    self.vardiff.with_mut(&vardiff_key, |vardiff_state| {
                        downstream
                            .standard_channels
                            .with_mut(&channel_id, |standard_channel| {
                                Self::run_vardiff_on_standard_channel(
                                    downstream_id,
                                    channel_id,
                                    standard_channel,
                                    vardiff_state,
                                    self.min_channel_nominal_hash_rate,
                                    &mut messages,
                                );
                            });
                        downstream
                            .extended_channels
                            .with_mut(&channel_id, |extended_channel| {
                                Self::run_vardiff_on_extended_channel(
                                    downstream_id,
                                    channel_id,
                                    extended_channel,
                                    vardiff_state,
                                    self.min_channel_nominal_hash_rate,
                                    &mut messages,
                                );
                            });
                    });
                })
                .is_none()
            {
                self.vardiff.remove(&vardiff_key);
                continue;
            }
        }

        for message in messages {
            // A send can only fail if the receiver side of the channel is closed.
            // Since this is an unbounded channel, it cannot fail due to capacity
            // limits (which would only apply to bounded channels).
            if let Err(e) = message.forward(&self.channel_manager_io).await {
                error!("Failed to forward message {e:?}");
            }
        }

        info!("Vardiff update cycle complete");
        Ok(())
    }

    /// Sends a CoinbaseOutputConstraints message to the template provider.
    ///
    /// # Purpose
    /// - Calculates the max coinbase output size and sigops for the coinbase outputs.
    /// - Sends the CoinbaseOutputConstraints message to the template provider.
    ///
    /// # Parameters
    /// - `coinbase_outputs`: The coinbase outputs to calculate the max coinbase output size and
    ///   sigops for.
    pub async fn coinbase_output_constraints(
        &self,
        coinbase_outputs: Vec<TxOut>,
    ) -> PoolResult<(), error::ChannelManager> {
        let msg = coinbase_output_constraints_message_with_offset(coinbase_outputs).map_err(|e| {
            error!(error = %e, "Configured coinbase outputs don't fit CoinbaseOutputConstraints");
            PoolError::shutdown(PoolErrorKind::CoinbaseOutputConstraints(e))
        })?;

        self.channel_manager_io
            .tp_sender
            .send(TemplateDistributionOwned::CoinbaseOutputConstraints(msg))
            .await
            .map_err(|e| {
                error!(error = ?e, "Failed to send CoinbaseOutputConstraints message to TP");
                PoolError::shutdown(PoolErrorKind::ChannelErrorSender)
            })?;

        Ok(())
    }

    /// Runs `f` while holding the downstream map entry guard.
    ///
    /// Use this when mutations must only happen if the downstream is still
    /// registered in the ChannelManager. Keep `f` short: do not perform blocking
    /// work, send/forward messages, or re-enter `self.downstreams` inside it.
    ///
    /// Returns the closure result if the downstream is registered. Returns
    /// `DownstreamNotFound` with a disconnect action if the downstream is no
    /// longer registered.
    #[allow(clippy::result_large_err)]
    fn with_registered_downstream<R, F>(
        &self,
        downstream_id: DownstreamId,
        f: F,
    ) -> PoolResult<R, error::ChannelManager>
    where
        F: FnOnce(&Downstream) -> PoolResult<R, error::ChannelManager>,
    {
        match self
            .downstreams
            .with(&downstream_id, |downstream| f(downstream))
        {
            Some(result) => result,
            None => Err({
                PoolError::disconnect(
                    PoolErrorKind::DownstreamNotFound(downstream_id),
                    downstream_id,
                )
            }),
        }
    }
}

#[derive(Debug, Clone)]
pub enum RouteMessageTo {
    /// Route to the template provider subsystem.
    TemplateProvider(TemplateDistributionOwned),
    /// Route to a specific downstream client by ID, along with its mining message.
    Downstream((DownstreamId, MiningOwned)),
}

impl From<TemplateDistributionOwned> for RouteMessageTo {
    fn from(value: TemplateDistributionOwned) -> Self {
        Self::TemplateProvider(value)
    }
}

impl From<(DownstreamId, MiningOwned)> for RouteMessageTo {
    fn from(value: (DownstreamId, MiningOwned)) -> Self {
        Self::Downstream(value)
    }
}

impl RouteMessageTo {
    pub async fn forward(self, channel_manager_io: &ChannelManagerIo) -> Result<(), PoolErrorKind> {
        match self {
            RouteMessageTo::Downstream((downstream_id, message)) => {
                let sender = channel_manager_io
                    .downstream_sender
                    .get_cloned(&downstream_id);

                if let Some(sender) = sender {
                    sender.send((message, None)).await?;
                } else {
                    debug!("Dropping message for downstream {downstream_id}: no longer connected");
                }
            }
            RouteMessageTo::TemplateProvider(message) => {
                channel_manager_io.tp_sender.send(message).await?;
            }
        }
        Ok(())
    }
}
