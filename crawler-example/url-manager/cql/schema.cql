-- Journal and snapshots of url-manager in cluster mode (pekko-persistence-cassandra 1.1, events-by-tag off), and the
-- waiting fetches of the queue (task-grid-store-cql). The tables of the plugin, as it creates them itself; applied
-- before the first start (init container of the stand, UrlManagerIT): autocreate by the plugin races with the first
-- recoveries.
-- For ScyllaDB; for Cassandra drop the `AND tablets` lines. Tablets are off: vnodes give a ring every driver knows.
-- Replication 1 - the stand with one node; production: 3 per datacenter, the journal read and written with QUORUM.

CREATE KEYSPACE IF NOT EXISTS url_manager
    WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
    AND tablets = {'enabled': false};

CREATE TABLE IF NOT EXISTS url_manager.all_persistence_ids (
    persistence_id text PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS url_manager.messages (
    persistence_id text,
    partition_nr bigint,
    sequence_nr bigint,
    timestamp timeuuid,
    event blob,
    event_manifest text,
    meta blob,
    meta_ser_id int,
    meta_ser_manifest text,
    ser_id int,
    ser_manifest text,
    timebucket text,
    writer_uuid text,
    tags set<text>,
    PRIMARY KEY ((persistence_id, partition_nr), sequence_nr, timestamp)
) WITH CLUSTERING ORDER BY (sequence_nr ASC, timestamp ASC);

CREATE TABLE IF NOT EXISTS url_manager.metadata (
    persistence_id text PRIMARY KEY,
    deleted_to bigint,
    properties map<text, text>
);

-- The waiting tasks of the queue partitions and their requests (CqlTaskStore.schema): the journal keeps only the light
-- events of a partition (slots, attempts, ends). A database partition per bucket of 1000 slots of a lane of a host;
-- a bucket that is done is dropped by one partition delete. A database partition per task for its requests.
CREATE TABLE IF NOT EXISTS url_manager.queue_tasks (
    partition text,
    lane int,
    bucket bigint,
    seq bigint,
    task_id text,
    payload blob,
    payload_location text,
    payload_size bigint,
    payload_hash text,
    payload_encoding text,
    meta map<text, text>,
    PRIMARY KEY ((partition, lane, bucket), seq)
);

CREATE TABLE IF NOT EXISTS url_manager.queue_requests (
    partition text,
    task_id text,
    client text,
    consumer text,
    id text,
    tags map<text, text>,
    lane int,
    seq bigint,
    payload_hash text,
    PRIMARY KEY ((partition, task_id), client, consumer, id)
);

CREATE KEYSPACE IF NOT EXISTS url_manager_snapshot
    WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
    AND tablets = {'enabled': false};

CREATE TABLE IF NOT EXISTS url_manager_snapshot.snapshots (
    persistence_id text,
    sequence_nr bigint,
    meta blob,
    meta_ser_id int,
    meta_ser_manifest text,
    ser_id int,
    ser_manifest text,
    snapshot blob,
    snapshot_data blob,
    timestamp bigint,
    PRIMARY KEY (persistence_id, sequence_nr)
) WITH CLUSTERING ORDER BY (sequence_nr DESC);
