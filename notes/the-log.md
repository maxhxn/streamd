# The Log

Logs are there since the invention of computers.

Logs are data structure, a file or table of records or data timely arranged (append-only) just to fulfill the purpose of tracing the activities in distributed systems.

But we cannot continously append the logs as we will ran out of the space, to deal this issue we came up with certain strategies that we will discuss later.

## How databases uses Logs?

Logs serves as tracking the activities like updating, deleting, inserting, and reading of data so if a event like crash happens the state will be recoverable. Moreover logs are also used in databases to keep the remote replica databases in-sync. The logs in databases are just projection of tables, data structures and data in a database.  

Mainly logs are distinguished between two types in Databases:
- #### Physical Logging: 
    logging the SQL commands that modified the data.
- #### Logical Logging:
    logging the actual row (data) that is modified

Recording the changes of a table in form of logs, can help in recreating that table, such logs can be called "changelog".


## Logs in Distributed Systems
Logs in distributed systems mainly solves two problems:
- ordering changes
- distributing data across systems (syncing)

Mainly there are two approaches to process and replicate the data in distributed systems:

### State Machine Model or Active-Active Model:
    The incoming requests are logged and all replicas process it one by one

### Primary-Backup Model:
    One replica is selected as leader, it processes the request and update the state and other replicas then follow the changed state and get synced-in.

### how can we build reliable data flow throughout all the data systems in an organization?

The two trends made the data integration harder:
- Event data firehose
- Specialized database

The combination of more data of more varieties and a desire to get this data into more systems leads to a huge data integration problem.

## Major Optimizations to build a scalable event broker
- Partitioning of a topic can improve the throughput which gives:
    - Parallel writes.
    - Parallel reads.
    - Horizontal scalability.
    - Independent partition replication.
    - More consumer concurrency.
- Batching the events, it can happen different stages like from producer to broker or from broker to consumer etc.
- avoid unnecessary data copies, use common binary representation, reach zero-copy transfers
- Replication: each partition can have multiple replicas

## Stream Processing: A Log is more than a message queue
A stream is a continuously growing sequence of events.
A stream processor:
1. Reads events from one or more logs.
2. Performs transformations or calculations.
3. Publishes results into another log or storage system.

### Buffering and Backpressure
We also need to take care of buffering and backpressure.

### Stateful Stream processing
We also need to maintain the changelog for the consumers to maintain their local state.

### Retention and log compaction
You cannot store every event forever without considering storage costs.
We need to imply clean-up strategies.
1. Time or size based retention => useful for evetn streams
2. Compaction (just keep the latest version of the data) => useful maintaining keyed states

## Separating the log layer from serving layer
The log is the source of truth for the changes.The serving systems build their own representations from those changes.

### Read you own writes:
each request should contain the required offset of the log so if consumer asks for log the serving node should wait until it has the latest log.
It is called read your own writes semantics

