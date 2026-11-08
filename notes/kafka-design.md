# Kafka Design
Design supports the following:
- low latency
- high throughput in terms of large backlogs
- real time processing
- distributed and partitioned

## Partitions, Logs and Topics
- ### Topic:
    A topic is logical category of events.

- ### Partition:
    To avoid topic becoming the bottleneck we partitoned the topic to distribute traffic,a partiton is independent ordered log, has its own offset, processed independently and there is no global ordering of log.
    It is a horizontal scalability.

- ### Partitioned by key:
    Each partition is uniquely identified by the key, so it can be accessed, keys created using hash:
        partition = hash(key) % N

## Handling Persistence:
Kafka heavily uses file system, we have common perception that disks are slow so we should use RAM, but infact disk can be both slower and faster than you expect depends on how you use it.

- Kafka writes messages sequentially to disks and relies heavily on OS pagecache.

- linear reads and writes are predictable although modern operating systems provides read ahead and write behind techniques for faster results.

This means kafka don't manage the cache instead uses OS and avoids the overhead. The flow looks like this.

```
    kafka process ---> filesystem ---> OS pagecache (RAM)---> physical disk

```

#### Have to care about the following things for persistence.
- writes accepted into the OS
- writes flushed to the persistent storage
- writes replicated to the replicas (followers)
- writes commited and acknowledged

## Why using B-tree will not be the smart approach?
- in systems like kafka we don't need support for arbitrary message retrieval.
- we just concern with orderly append and reading from a particular offset.

## Segment Based Log storage:
- active segment recieves the records
- old records serves as read only
- index files help to locate the offsets
- time indexes help to locate the offsets by using timstamp

## Read Efficiency
- #### Batching:
    instead of sending each message one by one increasing networking latency and round trips we batch them to save time

- #### Compression:
    each batch is compressed before sending saves memory

- #### Zero copy transfer:
    instead of copying data on the way transfering kafka uses linux based "sendFile()" which is faster.

    ##### Naive Implementation:
        Disk -> pagecache -> user-space buffer -> socket buffer -> network card
    
    ##### Optimized way:
        Disk -> pagecache -> sendfile() -> network

## Producer Architecture
Producer has two resonsibilities;
- decide where the event will go
- send it efficiently and reliably
### Producer communicated directly to leader
#### Kafka avoids the separate routing layer:
    producer -> request metadata -> find partition leader -> send directly to leader

#### Metadata tells:
- how many brokers are available
- which partiton exists
- which broker leads partition

### Producer side partition selection
- producer can select partition explicitly
- distribute events among them
- use a key partitioner

## Consumer Architecture
There are two strategies of consuming messages:
- Push method
- pull method

Kafka uses pull model to avoid the consumer becoming overwhelmed with high influx of messages, allowing consumer to choose the amount of messages it can consume at a time.

#### Caveat:
if there are no messages then consumer will keep pulling and wasted CPU and network:
Kafka introduces long polling here:
- wait 500ms if no records are available
- return when new data arrives or time-out expires

## Offsets and Consumer Groups
- Each consumer will maintain offset per topic per partition
- consumers will be groups, can consume from one topic
- one consumer allowed per partition
- each of them in independent of thier offsets

## Offset commit problem:
- #### commit before processing:
    guarantess at most once processing even if system crashed after processing it will not recieve the same data again.

- #### commit after processing:
    guaranteed at least once processing and if system crashes it will receive the same data again.

- Consumer position and committed offset will not always be equal, they are two different things and maintaining both contiguously is important.

## Delivery Guarantess: At least one, at most once and exactly-once
Kafka distributes the guarantee problem between two independent problems:
- producer to broker durability
- broker to consumer processing

### Producer Delivery
Producer -> Broker -> Write event -> Send ACK

- ##### What happens if the broker successfully writes the event but the acknowledgement never reaches the producer?
the producer will never know whether the event was written or not, it retries and produce the duplicate.Kafka addresses with with idempotent producers.

- ##### What happens if the processor publishes the output successfully but crashes before committing its input offset?

After restarting, it reads the same input again and publishes another output. Now you have duplicate output.

Kafka solves this for Kafka-to-Kafka processing through transactions.

It can atomically commit:
- Output records.
- The consumer offsets corresponding to the input records.

- ##### What exactly-once does NOT mean ?
It does not magically guarantee that an external API call happens exactly once. You need idempotency keys, deduplication or coordination with the external system.

## Replication
- Replication happens at partition level. Each replica just remains in sync with the leader, reads the logs from it and keep up to date to be a leader in future if leader failed. Replicas pull data or logs sequence from the leader so it can batch them to make process efficient.
- ##### In-sync replicas:
    kafka maintains the in-sync replicas and so it can quickly replace the leader, often called ISRs.
- ##### High Watermark:
    The high watermark is the boundary up to which records are considered committed and safe for consumers to read. If partition fails the consumer will never see the uncommitted records.

In modern Kafka, KRaft provides cluster metadata management and controller coordination without ZooKeeper.

- ##### Unclean leader election
    if all replicas are not in sync then there are two options:
    - option-1: wait for a replica to resynchronize
    - option-2: promote an out of syn replica

    this is a classic consistency versus availability trade off

## Log Compaction:
- ##### Time based retention:
    after a certain period of time the logs will be deleted.
- ##### Key-based Compaction:
    keep the latest values of keys

## Qoutas
if broker serves 100 applications and one suddenly publishes 10 times more than its traffic without resource limit it consumes more resources results in degrading experience for others.

Two important categories:

- ##### Network bandwidth quotas
    Limit how much data a client group can send or fetch.
- ##### Request rate quotas
    Limit the share of broker request-processing resources consumed by a client group.