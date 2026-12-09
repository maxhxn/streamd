# streamd

A small single-node append-only log engine in Rust. It simulates a Kafka-like produce/consume flow locally: a producer appends records to segmented log files while a consumer reads up to the high watermark and commits offsets.

## Current features

- Append-only segmented log (`data/segments/<base_offset>.log`)
- Binary record format: `[offset u64][len u32][crc32 u32][payload]`
- CRC32 validation on read; torn/invalid tail is ignored/truncated during recovery
- Sparse per-segment index (`data/indexes/<base_offset>.index`) for offset lookup
- Startup recovery: scans the active segment, restores `next_offset`, and repairs index entries past the valid log end
- Group-commit fsync policy (`SYNC_EVERY_N_RECORDS`) and fsync on segment rotation
- High-watermark tracking (consumers only read committed/appended range exposed by the log)
- File-backed consumer group offsets (`data/offsets/<group>/<topic>.offset`) with atomic commit
- Configurable runtime via environment variables / `.env`

## Not implemented yet

- Network server / protocol handling (`src/server`, `src/protocol` are placeholders)
- Topics/partitions metadata, replication, ISR, leader election
- Retention/compaction (`src/storage/retention.rs` is empty)
- `sendfile()` / zero-copy network reads

## Project layout

```text
src/
  main.rs            simulation: producer loop + consumer thread
  config.rs          SystemConfig loaded from env/.env
  consumer/
    group.rs         ConsumerGroup (next offset + commit)
    offset.rs        OffsetStore (atomic offset files)
  storage/
    log.rs           Log API (append/read/high watermark)
    segment.rs       segment lifecycle, recovery, rotation
    record.rs        record encode/decode + CRC
    index.rs         sparse index read/write/lookup
    retention.rs     (empty)
data/                runtime log/index/offset files
```

## Runtime flow

1. `Log::open` ensures `segments/` and `indexes/` exist, opens the active segment, scans/repairs the tail, and restores the next offset/high watermark.
2. Producer calls `Log::append`, which encodes a record, rotates the segment when size limit is reached, appends a sparse index entry every `IDX_INTERVAL_BYTES`, writes to the OS page cache, and fsyncs every `SYNC_EVERY_N_RECORDS`.
3. Consumer tracks `next_offset` via `ConsumerGroup`, reads records from the log up to the high watermark, writes processed output, then commits the next offset atomically.
4. On restart, the log recovers from segment/index files and the consumer resumes from its committed offset.

## Configuration

`SystemConfig::load()` reads `.env` (if present) and environment variables:

| Variable | Default | Description |
|---|---:|---|
| `SEGMENT_MAX_SIZE` | `1048576` | Max segment size in bytes before rotation |
| `IDX_INTERVAL_BYTES` | `4096` | Bytes between sparse index entries |
| `MAX_RECORD_LEN` | `16777216` | Max record payload size |
| `SYNC_EVERY_N_RECORDS` | `1000` | Fsync log/index every N appends (`0` disables periodic fsync) |
| `PRODUCE_BURST` | `100` | Records produced per simulation burst |
| `PRODUCE_PAUSE` | `100` | Producer pause between bursts (ms) |
| `CONSUMER_POLL` | `50` | Consumer poll interval when no data is available (ms) |

## Run

```bash
cargo run
```

The simulation writes consumed payloads to `output.log` and stores log data under `data/`.

## Test

```bash
cargo test
```
