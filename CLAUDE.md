# codecrafters-redis-rust

A Redis server implementation in Rust, built incrementally through the [CodeCrafters Redis challenge](https://codecrafters.io/challenges/redis). Implements the RESP (Redis Serialization Protocol) over async TCP using Tokio.

## Build & Run

```sh
cargo build
cargo run

# CodeCrafters local test runner (outputs to /tmp/codecrafters-build-redis-rust/release/)
./your_program.sh
```

Remote test harness scripts: `.codecrafters/compile.sh` and `.codecrafters/run.sh`

- Rust edition: 2024
- Build target: Rust 1.94 (per `codecrafters.yml`)

## Architecture

Three source files:

| File | Role |
|------|------|
| [src/main.rs](src/main.rs) | Tokio async TCP listener on `127.0.0.1:6379`; spawns one task per connection |
| [src/parser.rs](src/parser.rs) | Zero-copy RESP frame parser |
| [src/redis_server.rs](src/redis_server.rs) | Command dispatch, handlers, and in-memory store |

### Key data structures

```rust
// In-memory store, shared across async tasks
RedisServer {
    database: Arc<Mutex<HashMap<String, Entry>>>
}

// Per-key entry with optional TTL
Entry {
    data: RedisValue,
    expires: Option<Instant>   // lazy expiry — checked on GET
}

// Supported value types
enum RedisValue {
    Text(String),              // SET / GET
    List(VecDeque<String>)     // LPUSH / RPUSH / LPOP / LRANGE
}

// RESP protocol frames
enum RespFrame {
    Array(Vec<RespFrame>),
    BulkString(Vec<u8>),
    Error(String)
}
```

## Implemented Commands

| Command | Notes |
|---------|-------|
| PING | Returns `+PONG` |
| ECHO | Echoes argument as bulk string |
| SET | Optional `EX` (seconds) / `PX` (milliseconds) TTL |
| GET | Returns nil on missing or expired key; WRONGTYPE on wrong value type |
| LPUSH | Prepend one or more values; returns new list length |
| RPUSH | Append one or more values; returns new list length |
| LPOP | Remove from head; optional count parameter |
| LLEN | Returns list length |
| LRANGE | Subrange with negative-index support |
| CONFIG | Stub — returns empty array |

## Not Yet Implemented

- Persistence (RDB snapshots, AOF)
- Replication / clustering
- Transactions (MULTI / EXEC)
- Pub/Sub
- Authentication
- Active expiry (TTLs are only checked lazily on access)
- The vast majority of Redis commands

## Testing

No unit tests. To test manually:

```sh
./your_program.sh          # start the server
redis-cli ping             # should return PONG
redis-cli set foo bar ex 5 # SET with 5-second TTL
redis-cli get foo
```

Submit to CodeCrafters for automated stage validation.

## Conventions

- Keep `Mutex` critical sections short — lock, read/write, unlock; do not hold while doing I/O.
- Buffer read size is **512 bytes** (hardcoded in `main.rs` line ~44). Relevant if implementing commands with large payloads.
- RESP responses are written directly to `TcpStream` via helper methods at the bottom of `redis_server.rs` (`send_bulk_string`, `write_integer`, `write_resp_array`, etc.).
- Command names are uppercased before matching in `execute_command()`.
