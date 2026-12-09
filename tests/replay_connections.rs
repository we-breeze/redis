#![cfg(feature = "replay")]

#[path = "support/runtime.rs"]
mod runtime;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use brz_redis::resp::parser::{ParseResult, parse_reply};
use brz_redis::{Redis, RedisService, RedisServiceOptions, Value, cmd, pipe};
use bytes::{Buf, BytesMut};
use runtime::runtime_test;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

struct Request {
    wire: usize,
    args: Vec<String>,
    reply: oneshot::Sender<&'static [u8]>,
}

struct Server {
    connections: Arc<AtomicUsize>,
    requests: mpsc::UnboundedReceiver<Request>,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    async fn start() -> (Self, RedisService) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("{}:3", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        let (send, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                let (wire, _) = listener.accept().await.unwrap();
                let id = accepted.fetch_add(1, Ordering::SeqCst);
                sessions.spawn(serve(wire, id, send.clone()));
            }
        });
        let options = RedisServiceOptions::default()
            .with_password(Some("test".into()))
            .with_timeout(Duration::from_secs(5));
        let redis = RedisService::single_with_options(endpoint, options)
            .await
            .unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        (
            Self {
                connections,
                requests,
                task,
            },
            redis,
        )
    }

    async fn next(&mut self, command: &str) -> Request {
        let req = timeout(Duration::from_secs(2), self.requests.recv())
            .await
            .expect("a command should arrive while the previous reply is held")
            .unwrap();
        assert_eq!(req.args[0], command);
        req
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(wire: TcpStream, id: usize, send: mpsc::UnboundedSender<Request>) {
    let (mut read, mut write) = wire.into_split();
    let (replies, mut outputs) = mpsc::unbounded_channel::<oneshot::Receiver<&'static [u8]>>();
    let reader = async {
        let mut bytes = BytesMut::new();
        let mut setup = ["AUTH", "SELECT"].into_iter();
        while read.read_buf(&mut bytes).await.unwrap_or(0) != 0 {
            while let ParseResult::Complete {
                value: Value::Array(values),
                consumed: used,
            } = parse_reply(&bytes.clone().freeze()).unwrap()
            {
                bytes.advance(used);
                let args: Vec<String> = values
                    .iter()
                    .map(|arg| {
                        std::str::from_utf8(arg.as_bytes().unwrap())
                            .unwrap()
                            .to_owned()
                    })
                    .collect();
                let (reply, response) = oneshot::channel();
                if replies.send(response).is_err() {
                    return;
                }
                if let Some(command) = setup.next() {
                    assert_eq!(args[0], command, "every new wire must run its handshake");
                    let _ = reply.send(b"+OK\r\n");
                } else if send
                    .send(Request {
                        wire: id,
                        args,
                        reply,
                    })
                    .is_err()
                {
                    return;
                }
            }
        }
    };
    let writer = async {
        while let Some(response) = outputs.recv().await {
            let Ok(bytes) = response.await else { return };
            if write.write_all(bytes).await.is_err() {
                return;
            }
        }
    };
    tokio::select! { _ = reader => (), _ = writer => () }
}

fn get(redis: &RedisService, key: &'static str) -> tokio::task::JoinHandle<String> {
    let redis = redis.clone();
    tokio::spawn(async move {
        let mut request = cmd("GET");
        request.arg(key);
        redis
            .command::<String>(&brz_ctx::Context::default(), request)
            .await
            .unwrap()
    })
}

runtime_test! {
async fn blocked_command_allows_an_independent_reply_and_cancellation_keeps_the_wire_busy() {
    let (mut server, redis) = Server::start().await;
    let client = redis.clone();
    let blocked = tokio::spawn(async move {
        client.evalsha::<_, _, _, i64>(&brz_ctx::Context::default(), "digest", ["a"], ["token"]).await
    });
    let first = server.next("EVALSHA").await;
    let second = get(&redis, "b");
    let b = server.next("GET").await;
    assert_ne!(first.wire, b.wire);
    let spare = b.wire;
    b.reply.send(b"+b\r\n").unwrap();
    assert_eq!(second.await.unwrap(), "b");
    assert!(!blocked.is_finished());

    blocked.abort();
    assert!(blocked.await.unwrap_err().is_cancelled());
    let next = get(&redis, "c");
    let c = server.next("GET").await;
    assert_eq!(c.wire, spare);
    c.reply.send(b"+c\r\n").unwrap();
    assert_eq!(next.await.unwrap(), "c");
    assert_eq!(server.connections.load(Ordering::SeqCst), 3);
    first.reply.send(b":1\r\n").unwrap();
    for _ in 0..3 {
        let request = get(&redis, "again");
        server.next("GET").await.reply.send(b"+ok\r\n").unwrap();
        assert_eq!(request.await.unwrap(), "ok");
    }
    assert_eq!(server.connections.load(Ordering::SeqCst), 3);
}
}

runtime_test! {
async fn pipeline_is_sent_on_one_available_wire_before_any_reply_is_read() {
    let (mut server, redis) = Server::start().await;
    let pending = get(&redis, "hold");
    let held = server.next("GET").await;
    let mut batch = pipe();
    batch.set("a", "one").unwrap().set("b", "two").unwrap();
    let mut result = redis.pipe(&brz_ctx::Context::default(), batch).await.unwrap();
    let first = server.next("SET").await;
    let second = server.next("SET").await;
    assert_eq!(first.args[1], "a");
    assert_eq!(second.args[1], "b");
    assert_eq!(first.wire, second.wire);
    assert_ne!(first.wire, held.wire);
    first.reply.send(b"+OK\r\n").unwrap();
    second.reply.send(b"+OK\r\n").unwrap();
    result.take::<()>().await.unwrap();
    result.take::<()>().await.unwrap();
    assert!(!pending.is_finished());
    held.reply.send(b"+hold\r\n").unwrap();
    assert_eq!(pending.await.unwrap(), "hold");
}
}

runtime_test! {
async fn connection_scoped_commands_and_following_operations_stay_on_the_same_wire() {
    let (mut server, redis) = Server::start().await;
    let client = redis.clone();
    let begin = tokio::spawn(async move { client.command::<String>(&brz_ctx::Context::default(), cmd("MULTI")).await.unwrap() });
    let multi = server.next("MULTI").await;
    let first = get(&redis, "first");
    let a = server.next("GET").await;
    let second = get(&redis, "second");
    let b = server.next("GET").await;
    assert_eq!((a.wire, b.wire), (multi.wire, multi.wire));
    multi.reply.send(b"+OK\r\n").unwrap();
    a.reply.send(b"+QUEUED\r\n").unwrap();
    b.reply.send(b"+QUEUED\r\n").unwrap();
    assert_eq!(begin.await.unwrap(), "OK");
    assert_eq!(first.await.unwrap(), "QUEUED");
    assert_eq!(second.await.unwrap(), "QUEUED");
    assert_eq!(server.connections.load(Ordering::SeqCst), 2);
}
}
