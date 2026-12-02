//! Independent operations can await differently ordered replies on separate
//! sockets. Each socket remains a normal authenticated, reconnecting brz-net Node.
use super::*;
use brz_net::NodeConnectionObserver;
use futures_util::future::{BoxFuture, Either};
use std::sync::Mutex;
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, timeout_at};

type RawResponse = ResponseFuture<RedisNodeResult>;
pub(super) type EndpointResponse = Either<RawResponse, BoxFuture<'static, RedisNodeResult>>;
type WireError = SessionError<RedisError>;

#[derive(Clone)]
pub(super) struct EndpointNode(Arc<Endpoint>);

struct Endpoint {
    key: NodeKey,
    options: NodeOptions,
    sessions: Mutex<Sessions>,
}

struct Sessions {
    wires: Vec<Wire>,
    pinned: bool,
}

#[derive(Clone)]
struct Wire {
    lease: Arc<()>,
    node: Node<RedisProtocol>,
    ready: watch::Receiver<bool>,
}

struct ConnectionState {
    ready: watch::Sender<bool>,
    metric: Option<Arc<dyn NodeConnectionObserver>>,
}

impl NodeConnectionObserver for ConnectionState {
    fn on_connection_state_change(&self, connected: bool) {
        self.ready.send_replace(connected);
        if let Some(metric) = &self.metric {
            metric.on_connection_state_change(connected);
        }
    }
}

impl Wire {
    fn open(key: &NodeKey, options: NodeOptions) -> brz_net::Result<Self> {
        let (ready, receiver) = watch::channel(false);
        let observer = ConnectionState {
            ready,
            metric: key.connection_metric(),
        };
        let node = key.connect(options, Some(Arc::new(observer)))?;
        Ok(Self {
            lease: Arc::new(()),
            node,
            ready: receiver,
        })
    }

    async fn connected(&self, start: Instant, options: NodeOptions) -> Result<(), WireError> {
        let mut ready = self.ready.clone();
        let budget = options.connect_timeout.min(options.request_timeout);
        timeout_at(start + budget, ready.wait_for(|connected| *connected))
            .await
            .map_err(|_| SessionError::Timeout { timeout: budget })?
            .map_err(|_| SessionError::Closed)?;
        Ok(())
    }
}

impl EndpointNode {
    pub(super) fn new(key: NodeKey, options: NodeOptions) -> brz_net::Result<Self> {
        let first = Wire::open(&key, options)?;
        Ok(Self(Arc::new(Endpoint {
            key,
            options,
            sessions: Mutex::new(Sessions {
                wires: vec![first],
                pinned: false,
            }),
        })))
    }

    pub(super) fn endpoint(&self) -> SocketAddr {
        self.0.key.endpoint
    }

    pub(super) fn is_connected(&self) -> bool {
        self.0.sessions.lock().expect("Redis sessions").wires[0]
            .node
            .is_connected()
    }

    fn reserve(&self, pins_connection: bool) -> Result<Wire, WireError> {
        let mut sessions = self.0.sessions.lock().expect("Redis sessions");
        sessions.pinned |= pins_connection;
        if sessions.pinned {
            return Ok(sessions.wires[0].clone());
        }
        // The request carries the lease into the RESP decoder. Once the
        // last reply is read or the wire resets, the session is reusable,
        // including when a caller has dropped or never polled its future.
        let mut disconnected = None;
        for wire in &sessions.wires {
            if Arc::strong_count(&wire.lease) == 1 {
                if wire.node.is_connected() {
                    return Ok(wire.clone());
                }
                disconnected = Some(wire);
            }
        }
        if let Some(wire) = disconnected {
            return Ok(wire.clone());
        }
        if sessions.wires.len() == MAX_IN_FLIGHT {
            return Err(SessionError::Busy);
        }
        let wire = Wire::open(&self.0.key, self.0.options)
            .map_err(|error| SessionError::Routing(Arc::new(error)))?;
        sessions.wires.push(wire.clone());
        Ok(wire)
    }

    pub(super) fn request_with(
        &self,
        build: impl FnOnce() -> RedisRequest,
    ) -> Result<EndpointResponse, WireError> {
        self.request(build())
    }

    pub(super) fn request(&self, mut request: RedisRequest) -> Result<EndpointResponse, WireError> {
        let wire = self.reserve(request.pins_connection)?;
        request.wire_lease = Some(wire.lease.clone());
        if wire.node.is_connected() {
            return wire.node.request(request).map(Either::Left);
        }
        if wire.node.stats().successful_connections != 0 {
            return Err(SessionError::Unavailable);
        }
        let options = self.0.options;
        let start = Instant::now();
        Ok(Either::Right(Box::pin(async move {
            wire.connected(start, options).await?;
            let response = wire.node.request(request)?;
            drop(wire);
            receive_before(start, options.request_timeout, response).await
        })))
    }

    pub(super) fn request_batch(
        &self,
        mut requests: Vec<RedisRequest>,
    ) -> Result<Vec<EndpointResponse>, WireError> {
        let wire = self.reserve(requests.iter().any(|request| request.pins_connection))?;
        for request in &mut requests {
            request.wire_lease = Some(wire.lease.clone());
        }
        if wire.node.is_connected() {
            return Ok(wire
                .node
                .request_batch(requests)?
                .into_iter()
                .map(Either::Left)
                .collect());
        }
        if wire.node.stats().successful_connections != 0 {
            return Err(SessionError::Unavailable);
        }
        let options = self.0.options;
        let start = Instant::now();
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..requests.len())
            .map(|_| oneshot::channel::<Result<RawResponse, WireError>>())
            .unzip();
        // A returned PipeResponse represents an already submitted batch.
        // Hand off the entire batch even if individual handles are dropped.
        tokio::spawn(async move {
            let responses = match wire.connected(start, options).await {
                Ok(()) => wire.node.request_batch(requests),
                Err(error) => Err(error),
            };
            match responses {
                Ok(responses) => {
                    for (send, response) in senders.into_iter().zip(responses) {
                        let _ = send.send(Ok(response));
                    }
                }
                Err(error) => {
                    for send in senders {
                        let _ = send.send(Err(error.clone()));
                    }
                }
            }
        });
        Ok(receivers
            .into_iter()
            .map(|receiver| {
                let response: BoxFuture<'static, RedisNodeResult> = Box::pin(async move {
                    let raw = receiver.await.map_err(|_| SessionError::Closed)??;
                    receive_before(start, options.request_timeout, raw).await
                });
                Either::Right(response)
            })
            .collect())
    }
}

async fn receive_before(
    start: Instant,
    budget: Duration,
    response: RawResponse,
) -> RedisNodeResult {
    timeout_at(start + budget, response)
        .await
        .map_err(|_| SessionError::Timeout { timeout: budget })?
}

impl Cmd {
    /// Entering a connection-local mode keeps later requests on the original
    /// session, including raw commands issued across separate API calls.
    pub(crate) fn pins_connection(&self) -> bool {
        const SESSION_COMMANDS: &[&[u8]] = &[
            b"ASKING",
            b"AUTH",
            b"CLIENT",
            b"DISCARD",
            b"EXEC",
            b"HELLO",
            b"MONITOR",
            b"MULTI",
            b"PSUBSCRIBE",
            b"PUNSUBSCRIBE",
            b"QUIT",
            b"READONLY",
            b"READWRITE",
            b"RESET",
            b"SELECT",
            b"SSUBSCRIBE",
            b"SUBSCRIBE",
            b"SUNSUBSCRIBE",
            b"UNSUBSCRIBE",
            b"UNWATCH",
            b"WATCH",
        ];
        self.arg_at(0).is_some_and(|name| {
            SESSION_COMMANDS
                .iter()
                .any(|command| name.eq_ignore_ascii_case(command))
        })
    }
}
