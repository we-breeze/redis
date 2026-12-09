# brz-redis

An asynchronous Redis client built on `brz-net`, with multiplexed connections,
master/replica routing, client-side sharding, and typed command results.

The application supplies connection configuration. The library does not read
service-registry directories or depend on a particular configuration service.

## Configuration

```rust,no_run
use brz_redis::{Redis, RedisBytes, RedisConfig, RedisService, RedisServiceOptions};

# async fn example() -> brz_redis::RedisResult<()> {
let config = RedisConfig::single("127.0.0.1:6379")
    .with_options(RedisServiceOptions::default());
let service = RedisService::from_config(config).await?;
let value: Option<RedisBytes> = service.get("example:key").await?;
# Ok(())
# }
```

`RedisConfig` contains:

- `shards: Vec<RedisShardConfig>`: ordered master/replica groups.
- `routing: ShardRouting`: hash and distribution algorithms.
- `options: RedisServiceOptions`: authentication, deadlines, DNS refresh, and
  replica balancing settings.

Each `RedisShardConfig` has a `master` address and a `slaves` list. Addresses use
`host:port[:db]`. Writes go to the master and reads use the replicas. A single
endpoint fills both roles using independent read and write connections.

Use `RedisConfig::noshard(master, replicas)` for one group, or
`RedisConfig::sharded(shards, routing)` for multiple groups. Shard order affects
key placement. The existing `RedisService::single`, `noshard`, `sharded`, and
`*_with_options` constructors remain available.

Pass passwords separately with `RedisServiceOptions::with_password`. The Debug
representation redacts the password. Authentication and database selection run
before commands on initial connection and reconnection.

## Configuration providers

Applications can implement `RedisConfigProvider` for asynchronous configuration
loading:

```rust,no_run
use brz_redis::{RedisConfig, RedisConfigFuture, RedisConfigProvider, RedisService};

struct AppConfig {
    endpoint: String,
}

impl RedisConfigProvider for AppConfig {
    fn load(&self) -> RedisConfigFuture<'_> {
        Box::pin(async move { Ok(RedisConfig::single(&self.endpoint)) })
    }
}

# async fn example() -> brz_redis::RedisResult<()> {
let provider = AppConfig { endpoint: "127.0.0.1:6379".into() };
let service = RedisService::from_provider(&provider).await?;
# Ok(())
# }
```

Providers can also be passed as `&dyn RedisConfigProvider`. The service loads one
snapshot, validates it, and does not retain or poll the provider. Load failures
propagate to the caller. Logical topology stays fixed; hostname IPv4 addresses
continue to refresh through DNS.

## Commands and routing

The `Redis` trait provides string, hash, list, set, sorted-set, HyperLogLog,
expiration, scripting, and publish commands. Use `Cmd` and `Redis::command` for
additional commands. Typed `set_ex` sends `SETEX key seconds value`, and
`sismember` sends a read-only `SISMEMBER key member`. Command futures are `Send`
for generic `R: Redis` consumers. `RedisPipe` supports typed results for a single-shard
pipeline; multi-shard pipelines are rejected before sending.

One physical node owns one persistent multiplexed session. Admission fails fast
when the in-flight limit is reached. Request timeouts default to 200 ms and can
be configured separately for master and replica requests.

Enable `slow-log` to emit read or write attempts taking at least 200 ms to
`breeze.slow`. Generic commands include their command and arguments, capped at
2 KiB; native commands include their operation name. Keys and values can contain
credentials or user data, so use an appropriate log-retention policy. The
positional fields are component, read/write role, elapsed time, success, and
command detail; command detail is always the final field.

Hash and distribution variants retain their existing compatibility behavior.
Changing the configured algorithm, shard order, or shard count can change key
placement. The library does not provide distributed locks, cache policies, or
other application-level abstractions.

## Replay builds

Set `BRZ_REPLAY_TIMER_SOCKET` to the managed socket path at build time. Overlapping
operations on one endpoint borrow independently writable Redis sessions, so a
held response on one socket does not hold up another caller. The SDK opens an
additional socket on demand and reuses it after its replies have been read.
Each endpoint role starts with one connection and can grow to 256 concurrent
sessions. Every connection performs the configured authentication and database
selection, including after reconnect.

A finite pipeline uses one socket for all of its commands. Raw session controls
such as `SELECT`, `WATCH`, `MULTI` and `CLIENT` bind subsequent calls for that
endpoint role to the original socket. Channel subscriptions retain their
dedicated connections.

## Channel subscriptions

`RedisService::subscribe` opens a dedicated `brz-net` session to the same master
shard used by `publish` for that channel. It reuses the service password,
database and connection settings; ordinary commands keep their existing
multiplexed sessions. The method returns after validating the matching
`SUBSCRIBE` acknowledgement, retaining any publication received with that ACK.

```rust,no_run
use brz_redis::RedisService;

# async fn example() -> brz_redis::RedisResult<()> {
let service = RedisService::single("127.0.0.1:6379").await?;
let mut subscription = service.subscribe("callback:events").await?;
if let Some(message) = subscription.next_message().await? {
    let _channel: &[u8] = &message.channel;
    let _payload: &[u8] = &message.payload;
    // Decode application messages here; both fields preserve arbitrary bytes.
}
subscription.close().await?;
# Ok(())
# }
```

`next_message` has no command timeout and is cancellation safe. Applications can
wrap it in `tokio::time::timeout` for idle polling without losing a partial frame
or sending another command. A subscription buffers at most 256 messages. Queue
overflow, unexpected EOF and protocol failures terminate the session; already
queued messages remain ordered, followed by one error and then `None`. It never
transparently reconnects across potentially missed publications.

`close` waits for the physical connection to close without sending a Redis
command. Dropping the subscription also initiates closure. Use the separate
`unsubscribe` method when an explicit `UNSUBSCRIBE` and its zero-count ACK are
required. Both close methods are idempotent. This API currently subscribes to
one ordinary channel; pattern and sharded Pub/Sub subscriptions are not exposed.

## Metrics

Enable `metrics` for cumulative physical-access counts, failures, slow requests,
and duration sums through `brz-metrics`. Configure a business resource name with
`RedisServiceOptions::default().with_resource_name("backend")`.
The default name is the configured `host:port`. Labels separate `type="REDIS"`,
`name`, `endpoint`, and request `access="read"` / `"write"`.
Redis preserves the configured DNS hostname. A read retry on the master remains a read; mixed pipelines classify each command.

Connection metrics use `role="read"`
or `role="write"` for the independent master connection.
`brz_conn` is the current connection count; `brz_conn_total` counts successful
establishments including reconnects. SDK clones and connection reuse do not
increment the total. Compute CPS with `rate(brz_conn_total{type="REDIS"}[1m])`.

Registration happens during construction/topology rebuild. Request metric
updates use cached Copy handles, clocks and atomics; they allocate no label strings
and perform no registry lookup, including the first request. Total request counts
are obtained by summing access labels rather than recording a second aggregate.

## Validation

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
cargo test --workspace --all-targets --features metrics
cargo test --doc
```

Tests normally use local protocol fixtures. Tests against an actual Redis server
are opt-in:

```sh
BREEZE_REDIS_TEST_ENDPOINT=127.0.0.1:6379 \
  cargo test --features integration-tests --test integration
```

## Benchmarks

`tools/redis-bench` is a standalone, non-publishable workspace. It accepts either
`--direct host:port[:db]` or `--shards address,address,...`, constructs a
`RedisConfig`, and reports throughput, error rate, and latency percentiles.
Fault injection supports delays, resets, and outages. The tool uses the sibling
`../memory` crate for allocator statistics; it has no service-discovery dependency.

```sh
cargo run --release --manifest-path tools/redis-bench/Cargo.toml -- \
  --direct 127.0.0.1:6379 --concurrency 32 --ops 10000 hget

cargo run --release --manifest-path tools/redis-bench/Cargo.toml -- \
  --shards 127.0.0.1:6379,127.0.0.1:6380 --ops 10000 hmget
```

`bench.sh` starts disposable Docker containers using `redis:7` by default;
`bench_local.sh` uses local `redis-server` processes. Both support `MODE=direct`
and `MODE=shards`, with `MATRIX=1` selecting the fault-injection matrix. Run these
against dedicated benchmark instances because workloads write data.

## Releases

The GitHub workflows provide CI and manual publishing. Run **Actions → Publish**
on `main`, leaving `retry_tag` empty to allocate the next `v0.0.x` version. After
validation, the workflow pushes the version commit and tag atomically and
publishes using `CARGO_REGISTRY_TOKEN`. Normal pushes do not publish.

If uploading fails after tagging, rerun with the existing tag in `retry_tag`.

## License

Licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

## Crate naming

The package name is `brz-redis`; the Rust library name is `brz_redis`.
Use `brz_redis::...` in Rust code. This replaces the previous `redis`
library name. Existing explicit dependency aliases remain supported.

```toml
[dependencies]
brz-redis = "0.0.16"
```
