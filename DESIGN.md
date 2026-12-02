# High Level Design Decisions
This high level overview of complete system
![System Overview 1](./images/streamd_architecture.png)

### The complete flow of system would be something like this:

#### Startup

1. Load segments per partition, validate and truncate the tail of the active segment, rebuild any missing or corrupt index.
2. Restore the HW from checkpoint, elect or learn leaders.

#### Produce

3. Producer sends a batch with producer ID and sequence.
4. Leader dedups, appends to the active segment (page cache), and updates the sparse index.
5. Followers fetch and append. The leader advances the HW when the ISR has caught up.
6. Group-committed fsync runs in the background, and the producer is acked according to its acks setting.

#### Consume

7. Consumer reads its committed offset from the offsets store.
8. Broker finds the position through the sparse index and serves data up to the HW with sendfile().
9. Consumer processes the data, then commits its offset.
Background
10. Retention deletes expired segments. Compaction rewrites old segments by key, if enabled.
