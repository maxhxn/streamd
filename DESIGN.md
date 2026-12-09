# Design

`streamd` is a local, single-node, append-only log engine inspired by Kafka's storage model. The current implementation focuses on durable log storage, recovery, and a simple producer/consumer simulation.

## Implemented architecture

```text
Producer (main thread)
  -> Log::append
     -> encode record [offset|len|crc|payload]
     -> rotate segment if needed
     -> append sparse index entry (every IDX_INTERVAL_BYTES)
     -> append to active segment (page cache)
     -> fsync every N records / on rotation
     -> advance high watermark

Consumer thread
  -> ConsumerGroup loads committed offset
  -> Log::read (up to high watermark)
     -> locate segment by base offset
     -> sparse index lookup + sequential scan
     -> CRC/length validation
  -> write output
  -> atomically commit next offset
```

## Storage layout

```text
data/
  segments/<base_offset>.log   # append-only record data
  indexes/<base_offset>.index  # sparse (offset -> byte position) entries
  offsets/<group>/<topic>.offset
```

## Record and index format

- Record: `[offset u64 BE][len u32 BE][crc32 u32 BE][payload]`
- Index entry: `[offset u64 BE][byte_pos u64 BE]` (16 bytes, sparse)
- `offset` is a monotonically increasing record offset within the local log.

## Key behaviors

- **Startup recovery:** open active segment, scan records, truncate torn tail, rebuild/trim invalid index entries, restore `next_offset`/high watermark.
- **Append path:** single-process mutex-protected active segment; rotate when `size + record > SEGMENT_MAX_SIZE`.
- **Read path:** consumer can only read up to high watermark; lookup uses sparse index then scans forward.
- **Offsets:** consumer commits `next_offset` after processing/flush using temp-file + rename + fsync for atomicity.
- **Durability (v1):** group commit by record count (`SYNC_EVERY_N_RECORDS`); always fsync before rotation.

## Current limitations / planned work

- No network server or wire protocol (protocol/server modules are stubs).
- No topics/partitions registry or multi-topic log management.
- No replication, ISR, leader election, or acknowledgments.
- No retention/compaction policy.
- No zero-copy `sendfile()` path.
- Simulation uses a hardcoded message and writes consumed data to `output.log`.
