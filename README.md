# My Redis

A Redis-compatible in-memory data store server built from scratch in C# (.NET 10), developed through the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io) challenge.

No frameworks, no Redis libraries — the server speaks the RESP protocol directly over TCP and handles concurrent clients, replication, and persistence itself.

## Features

- **RESP protocol** — hand-written parser and writer (`src/RESP/`), concurrent client connections over TCP
- **Strings & keys** — `PING`, `ECHO`, `SET` (with `EX`/`PX` expiry), `GET`, `INCR`, `STRLEN`, `KEYS`, `TYPE`, `CONFIG GET`, `INFO`
- **Lists** — `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP`, blocking `BLPOP`
- **Streams** — `XADD`, `XRANGE`, `XREAD` (including blocking reads)
- **Sorted sets** — `ZADD`, `ZRANGE`, `ZRANK`, `ZCARD`, `ZSCORE`, `ZREM`
- **Geo** — `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (geohash-based)
- **Bitmaps** — `SETBIT`, `GETBIT`, `BITCOUNT`, `BITOP`
- **Pub/Sub** — `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`, with subscribed-mode command restrictions
- **Transactions** — `MULTI` / `EXEC` / `DISCARD` with optimistic locking via `WATCH` / `UNWATCH`
- **Replication** — master/replica setup with `PSYNC`, `REPLCONF`, `WAIT`, and write propagation to replicas
- **Persistence** — RDB snapshot loading (`dump.rdb`) and append-only file (AOF) with configurable fsync (`always` / `everysec` / `no`)
- **Authentication & ACL** — `AUTH` with per-connection enforcement, `ACL WHOAMI`, `ACL GETUSER`, `ACL SETUSER` with password rules (`>password`, `nopass`)

## Getting started

Requires the [.NET 10 SDK](https://dotnet.microsoft.com/download).

```bash
git clone https://github.com/AbdoAwwad93/My-Redis.git
cd My-Redis
dotnet run
```

The server listens on port `6379` by default. Connect with any Redis client:

```bash
redis-cli -p 6379
127.0.0.1:6379> SET greeting "hello" PX 5000
OK
127.0.0.1:6379> GET greeting
"hello"
```

## Configuration

| Flag | Default | Description |
| --- | --- | --- |
| `--port` | `6379` | Port to listen on |
| `--replicaof "<host> <port>"` | — | Run as a replica of the given master |
| `--dir` | current directory | Directory for the RDB file |
| `--dbfilename` | `dump.rdb` | RDB filename |
| `--appendonly` | `no` | Enable AOF persistence (`yes` / `no`) |
| `--appenddirname` | `appendonlydir` | AOF directory name |
| `--appendfilename` | `appendonly.aof` | AOF filename |
| `--appendfsync` | `everysec` | AOF fsync policy (`always` / `everysec` / `no`) |

Example — start a replica with AOF enabled:

```bash
dotnet run -- --port 6380 --replicaof "127.0.0.1 6379" --appendonly yes
```

## Project structure

```
src/
├── Program.cs              # Entry point, CLI flags
├── Server.cs               # TCP listener, client handling
├── ClientSession.cs        # Per-connection state (auth, transactions, subscriptions)
├── CommandProcessor.cs     # Command registration, AOF replay
├── CommandDispatcher.cs    # Dispatch, auth/subscription/transaction gating, write serialization
├── Store.cs                # In-memory data store
├── ReplicationManager.cs   # Replica tracking and write propagation
├── AofPersistence.cs       # Append-only file handling
├── RESP/                   # RESP parser and writer
├── Persistence/            # RDB loader
└── Commands/               # One handler per command, grouped by type
```

## What I learned

- How a wire protocol actually works: parsing RESP frames from a raw TCP stream, including partial reads and pipelining
- Managing per-connection state — authentication, transaction queues, and subscribed mode all live on the session, not the server
- Why Redis serializes writes, and how to keep replicas consistent with offset tracking and `WAIT`
- The trade-offs between RDB snapshots and AOF logging for durability vs. performance
- Optimistic locking with `WATCH`: tracking key versions so `EXEC` can abort when watched keys change

## Author

**Abdulrahman Awwad** — Backend Software Engineer (ASP.NET Core / .NET)
[GitHub](https://github.com/AbdoAwwad93) · [LinkedIn](https://www.linkedin.com/in/abdulrahmanawwad/)
