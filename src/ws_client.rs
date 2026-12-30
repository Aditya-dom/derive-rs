use std::{
    env::var,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use alloy::signers::local::PrivateKeySigner;
use anyhow::anyhow;
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{Sink, SinkExt, StreamExt};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Duration, Instant, MissedTickBehavior, interval, sleep},
};
use tracing::{debug, error, info, warn};
use yawc::{Frame, OpCode};

use crate::utils::single_spot_per_currency;
use crate::{
    models::{
        AssetType, GetAllInstrumentsRequest, Instrument, RiskUniverse,
        SetCancelOnDisconnectRequest, SetCancelOnDisconnectResponse, SpotAssetEntry,
    },
    namespaces::{
        fund_movements::FundMovementsNamespace, orders::OrdersNamespace, rfqs::RfqsNamespace,
        session_keys::SessionKeys, vaults::VaultsNamespace,
    },
    routing::{extract_channel, extract_id, extract_id_tail},
    rpc::Rpc,
    signing::sign_ws_login,
    subscriptions::Subscriptions,
    types::{
        ChannelResponse, ChannelSpec, ClientError, DispatchResult, Environment, Error, EventStream,
        ExternalEvent, InternalCommand, RequestScope, ResponseSender, RpcError, RpcResult,
        SubscriptionRoute, WsStream,
    },
};

const PING_INTERVAL: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_secs(7);

/// Above `READ_TIMEOUT`, so a dead socket is torn down and fails its pending requests first;
/// anything still outstanding after this is a venue that never answered.
const RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// A JSON-RPC request's envelope, serialized with its params in one pass. Before, the params
/// were made into a `serde_json::Value` tree first (`to_value`), wrapped into another one
/// (`json!`) and that tree written out: a map, a string per key and per value, then the text.
#[derive(Serialize)]
struct RpcRequest<'a, P> {
    jsonrpc: &'static str,
    id: u64,
    method: &'a str,
    params: P,
}

/// The text of request `id`: `{"jsonrpc":"2.0","id":..,"method":..,"params":..}`.
pub fn request_text(id: u64, method: &str, params: impl Serialize) -> Result<String, ClientError> {
    Ok(serde_json::to_string(&RpcRequest {
        jsonrpc: "2.0",
        id,
        method,
        params,
    })?)
}

/// The live socket's write half, shared by every caller and the connection task. `None` while
/// there is no socket: then a request waits in the command channel for the next one.
type Writer = Arc<Mutex<Option<SplitSink<WsStream, Frame>>>>;

/// Registers request `id` as pending, writes its text and waits for the answer, all within
/// `timeout`. It is registered before the write: the answer can come as soon as the text is out,
/// and an answer for an id that is not registered is dropped. A write held up by a socket that
/// takes nothing more counts against the same deadline. Nothing stays registered when this
/// returns an error.
async fn round_trip<S>(
    pending_requests: &DashMap<u64, ResponseSender>,
    writer: &Mutex<Option<S>>,
    queue: &mpsc::UnboundedSender<InternalCommand>,
    id: u64,
    method: &str,
    text: String,
    timeout: Duration,
) -> Result<Bytes, ClientError>
where
    S: Sink<Frame> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let (tx, rx) = oneshot::channel::<Bytes>();
    pending_requests.insert(id, tx);

    let exchange = async {
        if let Err(e) = write_now_or_queue(writer, queue, Frame::text(text)).await {
            error!("Failed to send RPC request: {e:?}");
            return Err(e);
        }
        Ok(rx.await?)
    };
    match tokio::time::timeout(timeout, exchange).await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(e)) => {
            pending_requests.remove(&id);
            Err(e)
        }
        Err(_) => {
            // Nothing will complete this oneshot; drop the slot rather than leak it.
            pending_requests.remove(&id);
            error!(
                "RPC {method} (id {id}) timed out after {}s",
                timeout.as_secs()
            );
            Err(ClientError::TimeoutError {
                method: method.to_string(),
                timeout_secs: timeout.as_secs(),
            })
        }
    }
}

/// Writes `frame` on the caller's own task when a socket is up, instead of handing it to the
/// connection task to write. Without a socket it is queued, and the queue is written on the next
/// socket before that socket is handed to the callers ([`hand_over_socket`]). The lock is held
/// for the whole write, so frames from concurrent callers never interleave, and the queue is only
/// added to under it. A write that fails takes the socket out: the connection then ends.
async fn write_now_or_queue<S>(
    writer: &Mutex<Option<S>>,
    queue: &mpsc::UnboundedSender<InternalCommand>,
    frame: Frame,
) -> Result<(), ClientError>
where
    S: Sink<Frame> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let mut live = writer.lock().await;
    let Some(sink) = live.as_mut() else {
        return queue
            .send(InternalCommand::Send(frame))
            .map_err(|e| ClientError::Transport(Box::new(e)));
    };
    if let Err(e) = sink.send(frame).await {
        *live = None;
        return Err(ClientError::Transport(Box::new(e)));
    }
    Ok(())
}

/// Hands a new socket's write half to the callers. What was queued while there was no socket is
/// written on it first, under the writer's lock: a caller that found no socket queued under the
/// same lock, so nothing sent after it goes out before it. Err when a write fails, or when the
/// client was shut down meanwhile.
async fn hand_over_socket<S>(
    writer: &Mutex<Option<S>>,
    mut sink: S,
    queue: &mut mpsc::UnboundedReceiver<InternalCommand>,
) -> Result<(), Error>
where
    S: Sink<Frame> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let mut live = writer.lock().await;
    while let Ok(command) = queue.try_recv() {
        match command {
            InternalCommand::Send(frame) => sink.send(frame).await?,
            InternalCommand::Close => {
                let _ = sink.close().await;
                return Err("the client was shut down before the socket was handed over".into());
            }
        }
    }
    *live = Some(sink);
    Ok(())
}

/// Writes `frame` on the connection's socket; Err when it is gone or the write fails.
async fn write_on(writer: &Writer, frame: Frame) -> Result<(), Error> {
    let mut live = writer.lock().await;
    let Some(sink) = live.as_mut() else {
        return Err("the socket was taken out after a failed write".into());
    };
    if let Err(e) = sink.send(frame).await {
        *live = None;
        return Err(Box::new(e));
    }
    Ok(())
}

/// Closes the connection's socket, if it is still there.
async fn close_on(writer: &Writer) {
    if let Some(mut sink) = writer.lock().await.take() {
        let _ = sink.close().await;
    }
}

#[inline(always)]
pub fn deserialise_to_type<T>(s: &Bytes) -> Result<T, serde_json::Error>
where
    T: DeserializeOwned,
{
    match serde_json::from_slice::<T>(s) {
        Ok(val) => Ok(val),
        Err(e) => {
            error!("Deserialization error: {e:?}");
            error!("Raw response: {}", String::from_utf8_lossy(s));
            Err(e)
        }
    }
}

pub struct WsClient {
    write_tx: mpsc::UnboundedSender<InternalCommand>,
    /// The live socket's write half: a request is written on the caller's task.
    writer: Writer,
    pending_requests: Arc<DashMap<u64, ResponseSender>>,
    pub public_subscriptions: Arc<DashMap<String, SubscriptionRoute>>,
    pub private_subscriptions: Arc<DashMap<String, SubscriptionRoute>>,
    next_id: Arc<AtomicU64>,
    shutdown_tx: watch::Sender<bool>,
    pub instruments_cache: Arc<DashMap<String, Instrument>>,
    pub erc20_cache: Arc<DashMap<String, SpotAssetEntry>>,
    pub risk_universe_cache: Arc<DashMap<String, RiskUniverse>>,
    connection_state_rx: watch::Receiver<ExternalEvent>,
    /// Kept rather than cloned per call, so the "seen" version persists and a transition that
    /// lands while the caller is away is still delivered.
    event_rx: Arc<Mutex<watch::Receiver<ExternalEvent>>>,
    current_connection_state: Arc<Mutex<ExternalEvent>>,
    /// One per successful connect. Two `Connected` observations with different epochs are
    /// different sockets.
    connection_epoch: Arc<AtomicU64>,
    supervisor_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    subscription_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    pub wallet: Option<PrivateKeySigner>,
    pub public_address: Option<String>,
    pub derive_wallet: Option<String>,
    pub subaccount_id: Option<u64>,
    pub environment: Environment,
}

impl WsClient {
    pub fn subscriptions(&self) -> Subscriptions<'_> {
        Subscriptions { client: self }
    }
    pub fn rpc(&self) -> Rpc<'_> {
        Rpc { client: self }
    }

    pub fn orders(&self) -> OrdersNamespace<'_> {
        OrdersNamespace { ws_client: self }
    }

    pub fn session_keys(&self) -> SessionKeys<'_> {
        SessionKeys { ws_client: self }
    }

    pub fn fund_movements(&self) -> FundMovementsNamespace<'_> {
        FundMovementsNamespace { ws_client: self }
    }

    pub fn rfqs(&self) -> RfqsNamespace<'_> {
        RfqsNamespace { ws_client: self }
    }

    pub fn vaults(&self) -> VaultsNamespace<'_> {
        VaultsNamespace { ws_client: self }
    }

    pub async fn from_env() -> Result<Self, ClientError> {
        let env_string = var("DERIVE_ENVIRONMENT")?;
        let environment = match Environment::from_str(&env_string) {
            Ok(env) => env,
            Err(_) => return Err(ClientError::EnvVar(std::env::VarError::NotPresent)),
        };
        let private_key = match var("DERIVE_PRIVATE_KEY") {
            Ok(v) => v,
            Err(e) => return Err(ClientError::EnvVar(e)),
        };
        let smart_contract_wallet_address = match var("DERIVE_WALLET") {
            Ok(v) => v,
            Err(e) => return Err(ClientError::EnvVar(e)),
        };
        let subaccount_id = match var("DERIVE_SUBACCOUNT_ID") {
            Ok(s) => match s.parse::<u64>() {
                Ok(id) => id,
                Err(e) => return Err(ClientError::Anyhow(anyhow!(e))),
            },
            Err(e) => return Err(ClientError::EnvVar(e)),
        };

        let client = WsClient::new(
            environment,
            Some(private_key),
            Some(smart_contract_wallet_address),
            Some(subaccount_id),
        )
        .await?;
        Ok(client)
    }

    pub async fn new_public(environment: Environment) -> Result<Self, ClientError> {
        let client = WsClient::new(environment, None, None, None).await?;
        client.wait_for_connection().await;
        Ok(client)
    }

    pub async fn new(
        env: Environment,
        private_key: Option<String>,
        derive_wallet: Option<String>,
        subaccount_id: Option<u64>,
    ) -> Result<Self, ClientError> {
        let url = env.get_url().to_string();
        let mut wallet = None;
        let mut public_address = None;
        match &private_key {
            Some(key) => {
                wallet = Some(
                    key.parse::<PrivateKeySigner>()
                        .expect("Invalid private key"),
                );
                public_address = Some(format!("{:?}", wallet.as_ref().unwrap().address()));
                info!(
                    "Creating WsClient in private mode with address: {}",
                    public_address.as_ref().unwrap()
                );
            }
            None => {
                info!("Creating WsClient in public mode");
            }
        }
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<InternalCommand>();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let pending_requests = Arc::new(DashMap::new());
        let public_subscriptions: Arc<DashMap<String, SubscriptionRoute>> =
            Arc::new(DashMap::new());
        let private_subscriptions: Arc<DashMap<String, SubscriptionRoute>> =
            Arc::new(DashMap::new());
        let next_id = Arc::new(AtomicU64::new(1));

        let (connection_state_tx, connection_state_rx) =
            watch::channel(ExternalEvent::Disconnected);

        let _ = connection_state_tx.send(ExternalEvent::Disconnected);

        let connection_epoch = Arc::new(AtomicU64::new(0));
        let writer: Writer = Arc::new(Mutex::new(None));

        let supervisor_handle = tokio::spawn(connection_supervisor(
            url,
            writer.clone(),
            cmd_rx,
            shutdown_rx,
            pending_requests.clone(),
            public_subscriptions.clone(),
            private_subscriptions.clone(),
            ConnectionAnnouncer {
                state_tx: connection_state_tx,
                epoch: connection_epoch.clone(),
            },
        ));

        let client = WsClient {
            write_tx: cmd_tx.clone(),
            writer,
            pending_requests: pending_requests.clone(),
            public_subscriptions: public_subscriptions.clone(),
            private_subscriptions: private_subscriptions.clone(),
            next_id: next_id.clone(),
            shutdown_tx: shutdown_tx.clone(),
            event_rx: Arc::new(Mutex::new(connection_state_rx.clone())),
            connection_state_rx,
            current_connection_state: Arc::new(Mutex::new(ExternalEvent::Disconnected)),
            connection_epoch,
            supervisor_handle: Arc::new(Mutex::new(Some(supervisor_handle))),
            subscription_tasks: Arc::new(Mutex::new(Vec::new())),
            wallet,
            public_address,
            derive_wallet,
            subaccount_id,
            instruments_cache: Arc::new(DashMap::new()),
            erc20_cache: Arc::new(DashMap::new()),
            risk_universe_cache: Arc::new(DashMap::new()),
            environment: env,
        };
        client.cache_instruments().await?;
        client.cache_erc20_assets().await?;
        client.cache_risk_universes().await?;
        Ok(client)
    }

    /// Sends `method` with `params` and waits for its answer. `params` is serialized straight
    /// into the request's text: a typed request goes in as it is (`&params`), a
    /// `serde_json::Value` as before.
    pub async fn send_rpc<T>(&self, method: &str, params: impl Serialize) -> Result<T, ClientError>
    where
        T: serde::de::DeserializeOwned + std::fmt::Debug,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let text = request_text(id, method, &params)?;

        let response = round_trip(
            &self.pending_requests,
            &self.writer,
            &self.write_tx,
            id,
            method,
            text,
            RPC_TIMEOUT,
        )
        .await?;

        match serde_json::from_slice::<RpcResult<T>>(&response) {
            Ok(result) => Ok(result.result),
            Err(parse_err) => {
                if let Ok(rpc_error) = serde_json::from_slice::<RpcError>(&response) {
                    error!(
                        "RPC error response: {:?}; raw: {}",
                        rpc_error.error,
                        String::from_utf8_lossy(&response)
                    );
                    Err(ClientError::RpcError {
                        error: rpc_error.error,
                    })
                } else {
                    error!(
                        "Failed to parse RPC response; raw: {}",
                        String::from_utf8_lossy(&response)
                    );
                    Err(ClientError::Parse(parse_err))
                }
            }
        }
    }

    pub async fn shutdown(&self, reason: &'static str) -> Result<(), ClientError> {
        info!("Shutdown requested: {reason}");
        self.public_subscriptions.clear();
        self.private_subscriptions.clear();
        let _ = self.shutdown_tx.send(true);
        let _ = self.write_tx.send(InternalCommand::Close);
        if let Some(handle) = self.supervisor_handle.lock().await.take() {
            match tokio::time::timeout(Duration::from_secs(5), handle).await {
                Ok(Ok(())) => {
                    info!("Supervisor task completed successfully");
                }
                Ok(Err(e)) => {
                    error!("Supervisor task panicked: {e:?}");
                    return Err(ClientError::Transport(Box::new(e)));
                }
                Err(e) => {
                    error!("Supervisor task timeout after 5s");
                    return Err(ClientError::Transport(Box::new(e)));
                }
            }
        }
        for task in self.subscription_tasks.lock().await.drain(..) {
            task.abort();
        }
        Ok(())
    }

    pub async fn subscribe<C>(&self, spec: C) -> Result<EventStream<C::Output>, ClientError>
    where
        C: ChannelSpec,
    {
        let channel = spec.channel();
        let scope = spec.scope();

        let _sub_result: ChannelResponse = self
            .send_rpc(
                "subscribe",
                serde_json::json!({
                    "channels": [channel.clone()]
                }),
            )
            .await?;

        let (tx, rx) = tokio::sync::broadcast::channel::<C::Output>(100);
        let route = SubscriptionRoute {
            type_name: std::any::type_name::<C::Output>(),
            dispatch: Arc::new(move |bytes: &Bytes| match C::decode(bytes) {
                Ok(parsed) => {
                    if tx.send(parsed).is_ok() {
                        DispatchResult::Delivered
                    } else {
                        DispatchResult::NoReceivers
                    }
                }
                Err(e) => {
                    warn!("Failed to decode subscription payload: {e:?}");
                    DispatchResult::DecodeError
                }
            }),
        };

        {
            match scope {
                RequestScope::Public => {
                    self.public_subscriptions.insert(channel.clone(), route);
                    info!("Subscribed to public channel: {channel}");
                }
                RequestScope::Private => {
                    self.private_subscriptions.insert(channel.clone(), route);
                    info!("Subscribed to private channel: {channel}");
                }
            }
        }
        Ok(tokio_stream::wrappers::BroadcastStream::new(rx))
    }

    pub async fn unsubscribe(&self, channel: &str) -> Result<(), ClientError> {
        let channel = channel.to_string();
        {
            if self.public_subscriptions.remove(&channel).is_some() {
                let _: ChannelResponse = self
                    .send_rpc(
                        "unsubscribe",
                        serde_json::json!({
                            "channels": [channel.clone()]
                        }),
                    )
                    .await?;
                info!("Unsubscribed from public channel: {channel}");
                return Ok(());
            }
        }
        {
            if self.private_subscriptions.remove(&channel).is_some() {
                let _: ChannelResponse = self
                    .send_rpc(
                        "unsubscribe",
                        serde_json::json!({
                            "channels": [channel.clone()]
                        }),
                    )
                    .await?;
                info!("Unsubscribed from private channel: {channel}");
                return Ok(());
            }
        }
        warn!("No active subscription found for channel: {channel}");
        Err(ClientError::Rpc(serde_json::json!({})))
    }

    pub async fn resubscribe_all(&self) -> Result<(), ClientError> {
        let public_channels: Vec<String> = self
            .public_subscriptions
            .iter()
            .map(|e| e.key().clone())
            .collect();
        let private_channels: Vec<String> = self
            .private_subscriptions
            .iter()
            .map(|e| e.key().clone())
            .collect();
        let all_channels: Vec<String> = public_channels
            .iter()
            .chain(private_channels.iter())
            .cloned()
            .collect();
        for attempt in 1..=5 {
            let res = self
                .send_rpc::<ChannelResponse>(
                    "subscribe",
                    serde_json::json!({
                        "channels": all_channels
                    }),
                )
                .await;
            match res {
                Ok(res) => {
                    info!(
                        "Re-subscribed to all channels: {all_channels:?}: response: {res:?} on attempt {attempt}"
                    );
                    return Ok(());
                }
                Err(e) => {
                    warn!("Failed to re-subscribe to channels: {e:?}; attempt {attempt}");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
        Err(ClientError::Rpc(serde_json::json!({
            "message": "Failed to re-subscribe to channels after multiple attempts"
        })))
    }

    /// Waits for the next connection state the caller has not acted on yet. Checks the current
    /// state before awaiting a change, so a transition that happened while the caller was away
    /// is still reported. Pair with [`WsClient::connection_epoch`] to tell sockets apart.
    pub async fn run_till_event(&self) -> ExternalEvent {
        let mut rx = self.event_rx.lock().await;
        loop {
            let state = *rx.borrow_and_update();
            {
                let mut current_state = self.current_connection_state.lock().await;
                if state != *current_state {
                    *current_state = state;
                    return state;
                }
            }
            if rx.changed().await.is_err() {
                return ExternalEvent::Exited;
            }
        }
    }

    pub fn connection_epoch(&self) -> u64 {
        self.connection_epoch.load(Ordering::Acquire)
    }

    pub async fn login(&self) -> Result<Vec<u64>, ClientError> {
        if self.wallet.is_none() {
            warn!("No wallet available for login");
            return Err(ClientError::Rpc(serde_json::json!({
                "message": "No wallet available for login"
            })));
        }
        if self.derive_wallet.is_none() {
            warn!("No derive wallet available for login");
            return Err(ClientError::Rpc(serde_json::json!({
                "message": "No derive wallet available for login"
            })));
        }
        let dw = self.derive_wallet.as_ref().unwrap();
        let wallet = self.wallet.as_ref().unwrap();
        let login_data = sign_ws_login(dw, wallet).await;

        self.send_rpc("public/login", login_data).await
    }

    pub async fn set_cancel_on_disconnect(
        &self,
        enabled: bool,
    ) -> Result<SetCancelOnDisconnectResponse, ClientError> {
        let dw = match &self.derive_wallet {
            Some(addr) => addr.clone(),
            None => {
                warn!("No derive wallet available for set_cancel_on_disconnect");
                return Err(ClientError::Rpc(serde_json::json!({
                    "message": "No derive wallet available for set_cancel_on_disconnect"
                })));
            }
        };
        let msg = SetCancelOnDisconnectRequest {
            enabled: Some(enabled),
            wallet: Some(dw),
        };
        self.send_rpc(
            "private/set_cancel_on_disconnect",
            serde_json::to_value(msg).map_err(ClientError::Parse)?,
        )
        .await
    }

    pub fn is_connected(&self) -> bool {
        *self.connection_state_rx.borrow() == ExternalEvent::Connected
    }

    pub async fn wait_for_connection(&self) {
        let mut rx = self.connection_state_rx.clone();

        if *rx.borrow_and_update() == ExternalEvent::Connected {
            let mut current_state = self.current_connection_state.lock().await;
            *current_state = ExternalEvent::Connected;
            return;
        }

        while rx.changed().await.is_ok() {
            if *rx.borrow_and_update() == ExternalEvent::Connected {
                let mut current_state = self.current_connection_state.lock().await;
                *current_state = ExternalEvent::Connected;
                return;
            }
        }
    }

    async fn cache_instruments(&self) -> Result<(), ClientError> {
        self.instruments_cache.clear();
        for asset_type in &[AssetType::Perp, AssetType::Erc20, AssetType::Option] {
            let params = GetAllInstrumentsRequest::builder()
                .expired(false)
                .instrument_type(*asset_type)
                .try_into()?;
            let instruments = self.rpc().market_data().get_all_instruments(params).await?;
            for instrument in &instruments.instruments {
                self.instruments_cache
                    .insert(instrument.instrument_name.clone(), instrument.clone());
            }
        }
        Ok(())
    }

    async fn cache_erc20_assets(&self) -> Result<(), ClientError> {
        let currencies = self.rpc().market_data().get_all_currencies().await?;
        let asset_name_to_erc20_details = single_spot_per_currency(
            currencies
                .into_iter()
                .map(|currency| (currency.currency, currency.spot)),
        )?;
        self.erc20_cache.clear();
        for (name, spot) in asset_name_to_erc20_details {
            self.erc20_cache.insert(name, spot);
        }
        Ok(())
    }

    async fn cache_risk_universes(&self) -> Result<(), ClientError> {
        let risk_universes = self.rpc().market_data().get_risk_universes().await?;
        self.risk_universe_cache.clear();
        for entry in risk_universes.iter() {
            if let Some(name) = &entry.name {
                debug!("Caching risk universe: {}", name);
                self.risk_universe_cache.insert(name.clone(), entry.clone());
            }
        }
        Ok(())
    }
}

struct ConnectionAnnouncer {
    state_tx: watch::Sender<ExternalEvent>,
    epoch: Arc<AtomicU64>,
}

impl ConnectionAnnouncer {
    fn send(&self, event: ExternalEvent) {
        self.state_tx.send(event).ok();
    }

    /// Bumps the epoch before announcing, so anyone woken by `Connected` reads the epoch of the
    /// socket they were woken for.
    fn connected(&self) {
        self.epoch.fetch_add(1, Ordering::Release);
        self.send(ExternalEvent::Connected);
    }
}

/// Opens the socket with Nagle's algorithm off (`TCP_NODELAY`); every other option is yawc's
/// default. Each request is one small frame, and with Nagle on the kernel holds a small write
/// back while an earlier one on the same socket is still unacknowledged: a request sent right
/// after another waits for the first one's ACK, which the venue may delay, before it leaves.
async fn open_socket(url: &str) -> yawc::Result<WsStream> {
    yawc::WebSocket::connect(url.parse().unwrap())
        .with_options(yawc::Options::default().with_no_delay())
        .await
}

#[allow(clippy::too_many_arguments)] // the shared state of one client, each its own
async fn connection_supervisor(
    url: String,
    writer: Writer,
    mut cmd_rx: mpsc::UnboundedReceiver<InternalCommand>,
    mut shutdown_rx: watch::Receiver<bool>,
    pending_requests: Arc<DashMap<u64, ResponseSender>>,
    public_subscriptions: Arc<DashMap<String, SubscriptionRoute>>,
    private_subscriptions: Arc<DashMap<String, SubscriptionRoute>>,
    announce: ConnectionAnnouncer,
) {
    debug!("Connection supervisor started for {url}");

    let mut attempts: u64 = 1;
    loop {
        if *shutdown_rx.borrow() {
            info!("Supervisor sees shutdown for {url}");
            announce.send(ExternalEvent::Disconnected);
            break;
        }

        match open_socket(&url).await {
            Ok(ws_stream) => {
                let (sink, stream) = ws_stream.split();
                // the socket goes to the callers before anyone is told it is up
                let result = match hand_over_socket(&writer, sink, &mut cmd_rx).await {
                    Ok(()) => {
                        announce.connected();
                        attempts = 1;
                        debug!("Connected to {url}");
                        run_single_connection(
                            &url,
                            stream,
                            &writer,
                            &mut cmd_rx,
                            &mut shutdown_rx,
                            &pending_requests,
                            &public_subscriptions,
                            &private_subscriptions,
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
                debug!("Connection to {url} ended with result: {result:?}");
                // no caller writes on a socket that is gone: from here they queue
                writer.lock().await.take();
                announce.send(ExternalEvent::Disconnected);

                for key in pending_requests
                    .iter()
                    .map(|e| *e.key())
                    .collect::<Vec<u64>>()
                {
                    if let Some((_, tx)) = pending_requests.remove(&key) {
                        let _ = tx.send(r#"{"error":"connection closed"}"#.into());
                    }
                }

                if *shutdown_rx.borrow() {
                    announce.send(ExternalEvent::Exited);
                    debug!("Shutdown after connection end for {url}");
                    break;
                }

                if cmd_rx.is_closed() {
                    announce.send(ExternalEvent::Exited);
                    debug!("Command channel closed for {url}, stopping supervisor");
                    break;
                }

                let cooldown_secs = attempts * 3;
                debug!("Reconnecting to {url} in {cooldown_secs}s (attempt {attempts})");
                tokio::time::sleep(std::time::Duration::from_secs(cooldown_secs.min(60))).await;
                attempts += 1;
            }
            Err(e) => {
                error!("Failed to connect to {url}: {e} on attempt {attempts}");
                if *shutdown_rx.borrow() || cmd_rx.is_closed() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs(attempts * 3)).await;
                attempts += 1;
                announce.send(ExternalEvent::Disconnected);
            }
        }
    }

    debug!("Connection supervisor exited for {url}");
}

#[allow(clippy::too_many_arguments)]
async fn run_single_connection(
    url: &str,
    mut ws: SplitStream<WsStream>,
    writer: &Writer,
    cmd_rx: &mut mpsc::UnboundedReceiver<InternalCommand>,
    shutdown_rx: &mut watch::Receiver<bool>,
    pending_requests: &Arc<DashMap<u64, ResponseSender>>,
    public_subscriptions: &Arc<DashMap<String, SubscriptionRoute>>,
    private_subscriptions: &Arc<DashMap<String, SubscriptionRoute>>,
) -> Result<(), Error> {
    let mut ping_interval = interval(PING_INTERVAL);
    ping_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let read_deadline = sleep(READ_TIMEOUT);
    tokio::pin!(read_deadline);

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                if let Err(e) = write_on(writer, Frame::ping(Vec::default())).await {
                    warn!("Failed to send ping for {url}: {e}");
                    return Err(e);
                }
            }

            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Shutdown requested for {url}");
                    close_on(writer).await;
                    return Ok(());
                }
            }

            maybe_cmd = cmd_rx.recv() => {
                match maybe_cmd {
                    // a caller queues only while the socket is out, here after a failed write:
                    // this write fails too and the connection ends
                    Some(InternalCommand::Send(msg)) => {
                        write_on(writer, msg).await?;
                    }
                    Some(InternalCommand::Close) => {
                        info!("Close command received for {url}");
                        close_on(writer).await;
                        return Ok(());
                    }
                    None => {
                        debug!("Command channel closed for {url}");
                        close_on(writer).await;
                        return Ok(());
                    }
                }
            }

            msg = ws.next() => {
                read_deadline.as_mut().reset(Instant::now() + READ_TIMEOUT);
                let Some(frame): Option<yawc::Frame> = msg else {
                    warn!("WebSocket stream ended for {url}");
                    return Ok(());
                };

                match frame.opcode() {
                    OpCode::Text | OpCode::Binary => {
                        handle_incoming(
                            frame.into_payload(),
                            pending_requests,
                            public_subscriptions,
                            private_subscriptions,
                        );
                    }
                    OpCode::Ping => {
                        write_on(writer, Frame::pong(Vec::default())).await?;
                    }
                    OpCode::Pong => {}
                    OpCode::Close => {
                        warn!("WebSocket closed for {url}");
                        return Ok(());
                    }
                    OpCode::Continuation => {}
                }
            }

            _ = &mut read_deadline => {
                warn!("WebSocket read timeout for {url} - connection appears dead");
                return Err("websocket read timeout".into());
            }
        }
    }
}

#[inline(always)]
pub fn handle_incoming(
    bytes: Bytes,
    pending_requests: &Arc<DashMap<u64, ResponseSender>>,
    public_subscriptions: &Arc<DashMap<String, SubscriptionRoute>>,
    private_subscriptions: &Arc<DashMap<String, SubscriptionRoute>>,
) {
    if let Some(id) = extract_id(&bytes)
        && let Some((_, tx)) = pending_requests.remove(&id)
    {
        let _ = tx.send(bytes);
        return;
    }

    if let Some(channel) = extract_channel(&bytes) {
        for routes in [private_subscriptions, public_subscriptions] {
            let stale = match routes.get(channel) {
                None => continue,
                Some(route) => match (route.dispatch)(&bytes) {
                    DispatchResult::Delivered => None,
                    DispatchResult::DecodeError => {
                        warn!(
                            "Decode error for channel {channel} as type {}",
                            route.type_name
                        );
                        None
                    }
                    DispatchResult::NoReceivers => Some(Arc::clone(&route.dispatch)),
                },
            };
            // The lookup's guard is gone here. Removing takes the shard's write lock, and
            // waiting for it while that guard is alive never returns.
            if let Some(stale) = stale {
                warn!("No receivers for channel {channel}, removing subscription");
                // Only the route that was tried: a new subscription to the channel may have
                // replaced it since.
                routes.remove_if(channel, |_, route| Arc::ptr_eq(&route.dispatch, &stale));
            }
            return;
        }
        warn!("No subscription handler for channel: {channel}");
        return;
    }

    // fallback to the extract_tail_id
    if let Some(id) = extract_id_tail(&bytes)
        && let Some((_, tx)) = pending_requests.remove(&id)
    {
        let _ = tx.send(bytes);
        return;
    }
    warn!(
        "Received unhandled message: {}",
        String::from_utf8_lossy(&bytes)
    );
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream};

    use base64::Engine;
    use sha1::{Digest, Sha1};

    use super::open_socket;

    /// Takes one connection and answers its upgrade request by hand (RFC 6455, 4.2.2). The
    /// server's end is returned so the connection stays open while the test looks at it.
    fn accept_one(listener: TcpListener) -> TcpStream {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut key = None;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("sec-websocket-key")
            {
                key = Some(value.trim().to_string());
            }
        }
        let key = key.expect("the request has no Sec-WebSocket-Key");
        let accept = base64::engine::general_purpose::STANDARD.encode(Sha1::digest(format!(
            "{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        )));
        write!(
            stream,
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        .unwrap();
        stream
    }

    #[tokio::test]
    async fn the_client_socket_has_nagle_off() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || accept_one(listener));

        let ws = open_socket(&url)
            .await
            .expect("handshake with the local server");
        let _server_end = server.join().unwrap();

        // SAFETY: the parts are only looked at, never read from or written to.
        let (framed, _, _) = unsafe { ws.split_stream() };
        let yawc::MaybeTlsStream::Plain(tcp) = framed.get_ref() else {
            panic!("a ws:// address gives a plain TCP stream");
        };
        assert!(
            tcp.nodelay().unwrap(),
            "TCP_NODELAY is off on the client's socket"
        );
    }
}

#[cfg(test)]
mod write_tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// A socket's write half for tests: keeps what is written, or refuses every write.
    #[derive(Default)]
    struct Recorded {
        frames: Vec<Vec<u8>>,
        broken: bool,
    }

    impl Sink<Frame> for Recorded {
        type Error = std::io::Error;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: Pin<&mut Self>, frame: Frame) -> Result<(), Self::Error> {
            if self.broken {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "broken",
                ));
            }
            self.frames.push(frame.into_payload().to_vec());
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    /// The fastest venue there can be: it answers a request while the request is being written.
    struct AnswersAtOnce {
        pending: Arc<DashMap<u64, ResponseSender>>,
    }

    impl Sink<Frame> for AnswersAtOnce {
        type Error = std::io::Error;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(self: Pin<&mut Self>, frame: Frame) -> Result<(), Self::Error> {
            let request: serde_json::Value = serde_json::from_slice(frame.payload()).unwrap();
            let id = request["id"].as_u64().unwrap();
            let no_subscriptions: Arc<DashMap<String, SubscriptionRoute>> = Arc::default();
            handle_incoming(
                Bytes::from(format!(r#"{{"id":{id},"result":"done"}}"#)),
                &self.pending,
                &no_subscriptions,
                &no_subscriptions,
            );
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A socket that takes nothing more: a write never completes.
    struct Full;

    impl Sink<Frame> for Full {
        type Error = std::io::Error;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn start_send(self: Pin<&mut Self>, _: Frame) -> Result<(), Self::Error> {
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn with_a_socket_up_the_callers_task_writes_and_nothing_is_queued() {
        let writer = Mutex::new(Some(Recorded::default()));
        let (queue, mut queued) = mpsc::unbounded_channel();
        write_now_or_queue(&writer, &queue, Frame::text("one"))
            .await
            .unwrap();
        write_now_or_queue(&writer, &queue, Frame::text("two"))
            .await
            .unwrap();
        let written = writer.lock().await.as_ref().unwrap().frames.clone();
        assert_eq!(written, [b"one".to_vec(), b"two".to_vec()]);
        assert!(
            queued.try_recv().is_err(),
            "nothing for the connection task"
        );
    }

    #[tokio::test]
    async fn without_a_socket_the_request_waits_for_the_connection_task() {
        let writer: Mutex<Option<Recorded>> = Mutex::new(None);
        let (queue, mut queued) = mpsc::unbounded_channel();
        write_now_or_queue(&writer, &queue, Frame::text("later"))
            .await
            .unwrap();
        match queued.try_recv() {
            Ok(InternalCommand::Send(frame)) => assert_eq!(frame.into_payload().to_vec(), b"later"),
            _ => panic!("queued for the connection task"),
        }
    }

    #[tokio::test]
    async fn requests_queued_without_a_socket_go_out_first_on_the_next_one() {
        let writer: Mutex<Option<Recorded>> = Mutex::new(None);
        let (queue, mut queued) = mpsc::unbounded_channel();
        write_now_or_queue(&writer, &queue, Frame::text("first"))
            .await
            .unwrap();
        write_now_or_queue(&writer, &queue, Frame::text("second"))
            .await
            .unwrap();
        hand_over_socket(&writer, Recorded::default(), &mut queued)
            .await
            .unwrap();
        write_now_or_queue(&writer, &queue, Frame::text("third"))
            .await
            .unwrap();
        let written = writer.lock().await.as_ref().unwrap().frames.clone();
        assert_eq!(
            written,
            [b"first".to_vec(), b"second".to_vec(), b"third".to_vec()]
        );
    }

    #[tokio::test]
    async fn a_shutdown_while_connecting_keeps_the_new_socket_from_the_callers() {
        let writer: Mutex<Option<Recorded>> = Mutex::new(None);
        let (queue, mut queued) = mpsc::unbounded_channel();
        queue.send(InternalCommand::Close).unwrap();
        let handed = hand_over_socket(&writer, Recorded::default(), &mut queued).await;
        assert!(handed.is_err());
        assert!(writer.lock().await.is_none());
    }

    #[tokio::test]
    async fn a_write_that_fails_is_an_error_and_takes_the_socket_out() {
        let broken = Recorded {
            broken: true,
            ..Recorded::default()
        };
        let writer = Mutex::new(Some(broken));
        let (queue, mut queued) = mpsc::unbounded_channel();
        let failed = write_now_or_queue(&writer, &queue, Frame::text("lost")).await;
        assert!(matches!(failed, Err(ClientError::Transport(_))));
        assert!(
            writer.lock().await.is_none(),
            "the connection task sees it gone"
        );
        assert!(queued.try_recv().is_err());
    }

    #[tokio::test]
    async fn an_answer_that_comes_during_the_write_reaches_the_caller() {
        let pending = Arc::new(DashMap::new());
        let writer = Mutex::new(Some(AnswersAtOnce {
            pending: pending.clone(),
        }));
        let (queue, _queued) = mpsc::unbounded_channel();
        let text = request_text(7, "public/get_time", serde_json::json!({})).unwrap();
        let answer = round_trip(
            &pending,
            &writer,
            &queue,
            7,
            "public/get_time",
            text,
            Duration::from_millis(200),
        )
        .await
        .expect("the answer was dropped: the request was not registered before its write");
        assert_eq!(&answer[..], br#"{"id":7,"result":"done"}"#);
        assert!(pending.is_empty());
    }

    #[tokio::test]
    async fn a_failed_write_leaves_nothing_registered() {
        let pending = DashMap::new();
        let broken = Recorded {
            broken: true,
            ..Recorded::default()
        };
        let writer = Mutex::new(Some(broken));
        let (queue, _queued) = mpsc::unbounded_channel();
        let failed = round_trip(
            &pending,
            &writer,
            &queue,
            8,
            "private/replace",
            "{}".into(),
            Duration::from_secs(1),
        )
        .await;
        assert!(matches!(failed, Err(ClientError::Transport(_))));
        assert!(pending.is_empty());
    }

    #[tokio::test]
    async fn a_write_the_socket_never_takes_ends_at_the_deadline_and_frees_the_socket() {
        let pending = DashMap::new();
        let writer = Mutex::new(Some(Full));
        let (queue, _queued) = mpsc::unbounded_channel();
        let call = round_trip(
            &pending,
            &writer,
            &queue,
            9,
            "private/replace",
            "{}".into(),
            Duration::from_millis(50),
        );
        let failed = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the write held the call past its deadline");
        assert!(matches!(failed, Err(ClientError::TimeoutError { .. })));
        assert!(pending.is_empty(), "nothing stays registered");
        assert!(
            writer.try_lock().is_ok(),
            "the socket is free for the next caller"
        );
    }
}
