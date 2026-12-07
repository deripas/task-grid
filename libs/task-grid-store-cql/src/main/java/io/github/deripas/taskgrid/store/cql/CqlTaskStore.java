package io.github.deripas.taskgrid.store.cql;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.queue.store.TaskStore;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * {@link TaskStore} on ScyllaDB / Cassandra: two tables in the keyspace of the application ({@link #schema}).
 * <ul>
 *   <li>{@code queue_tasks} - a task per slot; a database partition per bucket of a lane of a queue partition
 *   ({@code bucket = seq / bucket-size}), so that a long queue of one key does not make a large partition. The head
 *   is read by a slice of slots from a number, the slots read before are not scanned; a bucket whose slots are all
 *   done is dropped with one partition delete.</li>
 *   <li>{@code queue_requests} - the requests of a task; a database partition per task: a point read when a request
 *   comes (does the task wait already) and when the task finishes (whom to give the result).</li>
 * </ul>
 * Statements run with the execution profile of the settings (e.g. the profile of the journal). A queue partition is
 * written by one entity at a time: no lightweight transactions.
 * <p>
 * Read-your-writes is required: a partition decides by what it reads right after it wrote - a short read of the head
 * of a lane is "no more tasks there", the requests of a task decide whether it waits already - and its entity may
 * move to another node between the write and the read. The consistency of the profile must therefore be
 * {@code QUORUM}, {@code LOCAL_QUORUM} (one data center does the writes and the reads) or {@code ALL}, for reads and
 * writes alike; {@link #create} refuses another one.
 */
public final class CqlTaskStore implements TaskStore {
    /**
     * @param keyspace   of the tables, created beforehand ({@link #schema})
     * @param bucketSize slots of a lane in one database partition
     * @param profile    execution profile of the statements; {@code null} - the default one
     */
    public record Settings(
        String keyspace,
        int bucketSize,
        String profile
    ) {
        public Settings {
            Objects.requireNonNull(keyspace, "keyspace");
            if (bucketSize < 1) {
                throw new IllegalArgumentException("bucketSize must be >= 1: " + bucketSize);
            }
        }
    }

    private static final String TASKS = "queue_tasks";
    private static final String REQUESTS = "queue_requests";
    /**
     * Consistency levels with which a read sees every write before it (both of the level).
     */
    private static final Set<String> READ_YOUR_WRITES = Set.of(
        DefaultConsistencyLevel.QUORUM.name(), DefaultConsistencyLevel.LOCAL_QUORUM.name(), DefaultConsistencyLevel.ALL.name());

    private final CqlSession session;
    private final Settings settings;
    private final PreparedStatement put;
    private final PreparedStatement read;
    private final PreparedStatement remove;
    private final PreparedStatement drop;
    private final PreparedStatement dropBelow;
    private final PreparedStatement requests;
    private final PreparedStatement putRequest;
    private final PreparedStatement removeRequest;

    private CqlTaskStore(CqlSession session, Settings settings) {
        this.session = session;
        this.settings = settings;
        final String tasks = settings.keyspace() + "." + TASKS;
        final String requestsTable = settings.keyspace() + "." + REQUESTS;
        this.put = session.prepare("INSERT INTO " + tasks + " (partition, lane, bucket, seq, task_id, payload, payload_location,"
            + " payload_size, payload_hash, payload_encoding, meta) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
        this.read = session.prepare("SELECT seq, task_id, payload, payload_location, payload_size, payload_hash, payload_encoding,"
            + " meta FROM " + tasks + " WHERE partition = ? AND lane = ? AND bucket = ? AND seq >= ? AND seq < ? LIMIT ?");
        this.remove = session.prepare("DELETE FROM " + tasks + " WHERE partition = ? AND lane = ? AND bucket = ? AND seq = ?");
        this.drop = session.prepare("DELETE FROM " + tasks + " WHERE partition = ? AND lane = ? AND bucket = ?");
        this.dropBelow = session.prepare("DELETE FROM " + tasks + " WHERE partition = ? AND lane = ? AND bucket = ? AND seq < ?");
        this.requests = session.prepare("SELECT client, consumer, id, tags, lane, seq, payload_hash FROM " + requestsTable
            + " WHERE partition = ? AND task_id = ?");
        this.putRequest = session.prepare("INSERT INTO " + requestsTable + " (partition, task_id, client, consumer, id, tags, lane,"
            + " seq, payload_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)");
        this.removeRequest = session.prepare("DELETE FROM " + requestsTable
            + " WHERE partition = ? AND task_id = ? AND client = ? AND consumer = ? AND id = ?");
    }

    /**
     * Prepares the statements: the tables must exist.
     *
     * @throws IllegalArgumentException the consistency of the profile does not give read-your-writes
     */
    public static CqlTaskStore create(CqlSession session, Settings settings) {
        final DriverConfig config = session.getContext().getConfig();
        final DriverExecutionProfile profile = settings.profile() == null
            ? config.getDefaultProfile()
            : config.getProfile(settings.profile());
        requireReadYourWrites(profile.getString(DefaultDriverOption.REQUEST_CONSISTENCY), settings.profile());
        return new CqlTaskStore(session, settings);
    }

    /**
     * The tables of the store in the keyspace, {@code CREATE TABLE IF NOT EXISTS}: applied with the schema of the
     * application (its keyspace, its replication) before the first start.
     */
    public static List<String> schema(String keyspace) {
        return List.of(
            "CREATE TABLE IF NOT EXISTS " + keyspace + "." + TASKS + " ("
                + " partition text, lane int, bucket bigint, seq bigint, task_id text,"
                + " payload blob, payload_location text, payload_size bigint, payload_hash text, payload_encoding text,"
                + " meta map<text, text>,"
                + " PRIMARY KEY ((partition, lane, bucket), seq))",
            "CREATE TABLE IF NOT EXISTS " + keyspace + "." + REQUESTS + " ("
                + " partition text, task_id text, client text, consumer text, id text,"
                + " tags map<text, text>, lane int, seq bigint, payload_hash text,"
                + " PRIMARY KEY ((partition, task_id), client, consumer, id))");
    }

    @Override
    public CompletionStage<Void> put(
        PartitionKey partition,
        Slot slot,
        Task task
    ) {
        final Blob.Ref ref = task.payload() instanceof Blob.Ref r
            ? r
            : null;
        final ByteBuffer inline = task.payload() instanceof Blob.Inline i
            ? ByteBuffer.wrap(i.bytes())
            : null;
        return execute(put.bind(partition.value(), slot.lane(), bucket(slot.seq()), slot.seq(), task.id().value(), inline,
            ref == null ? null : ref.location(), ref == null ? null : ref.size(), ref == null ? null : ref.hash(),
            ref == null ? null : ref.encoding(), task.meta()));
    }

    @Override
    public CompletionStage<List<StoredTask>> read(
        PartitionKey partition,
        int lane,
        long from,
        long to,
        int limit
    ) {
        return read(partition, lane, from, to, limit, new ArrayList<>());
    }

    @Override
    public CompletionStage<Void> remove(PartitionKey partition, Slot slot) {
        return execute(remove.bind(partition.value(), slot.lane(), bucket(slot.seq()), slot.seq()));
    }

    /**
     * Drops the buckets all of whose slots are below {@code to}, from the bucket of {@code from}; the slots of a bucket
     * not done yet stay until a later release passes it.
     */
    @Override
    public CompletionStage<Void> release(
        PartitionKey partition,
        int lane,
        long from,
        long to
    ) {
        final List<CompletableFuture<Void>> drops = new ArrayList<>();
        for (long bucket = bucket(from); bucket < bucket(to); bucket++) {
            drops.add(execute(drop.bind(partition.value(), lane, bucket)).toCompletableFuture());
        }
        return CompletableFuture.allOf(drops.toArray(CompletableFuture[]::new));
    }

    /**
     * Drops the buckets all of whose slots are below {@code to}, from the bucket of {@code from}, and the slots below
     * {@code to} of the bucket of {@code to} by a range delete: a partition delete there would hide a task written
     * later at a higher slot by a node whose clock is behind.
     */
    @Override
    public CompletionStage<Void> clear(
        PartitionKey partition,
        int lane,
        long from,
        long to
    ) {
        final List<CompletableFuture<Void>> drops = new ArrayList<>();
        for (long bucket = bucket(from); bucket < bucket(to); bucket++) {
            drops.add(execute(drop.bind(partition.value(), lane, bucket)).toCompletableFuture());
        }
        if (to % settings.bucketSize() != 0) {
            drops.add(execute(dropBelow.bind(partition.value(), lane, bucket(to), to)).toCompletableFuture());
        }
        return CompletableFuture.allOf(drops.toArray(CompletableFuture[]::new));
    }

    @Override
    public CompletionStage<List<StoredRequest>> requests(PartitionKey partition, TaskId taskId) {
        return rows(requests.bind(partition.value(), taskId.value()), new ArrayList<>(), CqlTaskStore::request);
    }

    /**
     * One batch of one database partition: written all or nothing.
     */
    @Override
    public CompletionStage<Void> putRequests(
        PartitionKey partition,
        TaskId taskId,
        Collection<StoredRequest> written
    ) {
        final List<BoundStatement> statements = written.stream()
            .map(stored -> {
                final RequestId id = stored.request().id();
                return putRequest.bind(partition.value(), taskId.value(), id.client().value(), id.consumer().value(),
                    id.id().value(), stored.request().tags(), stored.slot().lane(), stored.slot().seq(), stored.payloadHash());
            })
            .toList();
        return batch(statements);
    }

    @Override
    public CompletionStage<Void> removeRequests(
        PartitionKey partition,
        TaskId taskId,
        Collection<RequestId> ids
    ) {
        final List<BoundStatement> statements = ids.stream()
            .map(id -> removeRequest.bind(partition.value(), taskId.value(), id.client().value(), id.consumer().value(),
                id.id().value()))
            .toList();
        return batch(statements);
    }

    /**
     * Bucket by bucket from {@code from} until {@code limit} tasks or {@code to}.
     */
    private CompletionStage<List<StoredTask>> read(
        PartitionKey partition,
        int lane,
        long from,
        long to,
        int limit,
        List<StoredTask> tasks
    ) {
        if (from >= to || tasks.size() >= limit) {
            return CompletableFuture.completedFuture(tasks);
        }
        final long bucket = bucket(from);
        final long end = Math.min(to, (bucket + 1) * settings.bucketSize());
        final BoundStatement slice = read.bind(partition.value(), lane, bucket, from, end, limit - tasks.size());
        return rows(slice, tasks, row -> task(lane, row))
            .thenCompose(read -> read(partition, lane, end, to, limit, read));
    }

    private <T> CompletionStage<List<T>> rows(
        BoundStatement statement,
        List<T> into,
        Function<Row, T> mapper
    ) {
        return session.executeAsync(profiled(statement)).thenCompose(page -> collect(page, into, mapper));
    }

    private CompletionStage<Void> batch(List<BoundStatement> statements) {
        if (statements.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        if (statements.size() == 1) {
            return execute(statements.getFirst());
        }
        return execute(BatchStatement.newInstance(BatchType.UNLOGGED, statements.toArray(BoundStatement[]::new)));
    }

    private CompletionStage<Void> execute(Statement<?> statement) {
        return session.executeAsync(profiled(statement)).thenApply(ignored -> null);
    }

    private Statement<?> profiled(Statement<?> statement) {
        return settings.profile() == null
            ? statement
            : statement.setExecutionProfileName(settings.profile());
    }

    /**
     * @param consistency of the requests of the profile
     * @throws IllegalArgumentException not one that gives read-your-writes
     */
    static void requireReadYourWrites(String consistency, String profile) {
        if (!READ_YOUR_WRITES.contains(consistency)) {
            throw new IllegalArgumentException("consistency " + consistency + " of the profile " + (profile == null ? "default" : profile)
                + " does not give read-your-writes, the task store needs one of " + READ_YOUR_WRITES);
        }
    }

    private long bucket(long seq) {
        return seq / settings.bucketSize();
    }

    private static <T> CompletionStage<List<T>> collect(
        AsyncResultSet page,
        List<T> into,
        Function<Row, T> mapper
    ) {
        page.currentPage().forEach(row -> into.add(mapper.apply(row)));
        return page.hasMorePages()
            ? page.fetchNextPage().thenCompose(next -> collect(next, into, mapper))
            : CompletableFuture.completedFuture(into);
    }

    private static StoredTask task(int lane, Row row) {
        final String location = row.getString("payload_location");
        final Blob payload = location == null
            ? Blob.of(bytes(row.getByteBuffer("payload")))
            : new Blob.Ref(location, row.getLong("payload_size"), row.getString("payload_hash"), row.getString("payload_encoding"));
        final Map<String, String> meta = row.getMap("meta", String.class, String.class);
        final Task task = new Task(new TaskId(row.getString("task_id")), payload, meta == null ? Map.of() : meta);
        return new StoredTask(new Slot(lane, row.getLong("seq")), task);
    }

    private static StoredRequest request(Row row) {
        final RequestId id = new RequestId(new ClientId(row.getString("client")), new ConsumerId(row.getString("consumer")),
            new ClientTaskId(row.getString("id")));
        final Map<String, String> tags = row.getMap("tags", String.class, String.class);
        return new StoredRequest(new Request(id, tags == null ? Map.of() : tags), new Slot(row.getInt("lane"), row.getLong("seq")),
            row.getString("payload_hash"));
    }

    private static byte[] bytes(ByteBuffer buffer) {
        if (buffer == null) {
            return new byte[0];
        }
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }
}
