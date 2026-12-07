package io.github.deripas.taskgrid.store.cql;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The store on a real ScyllaDB (Testcontainers): slots across buckets, payloads inline and by reference, requests.
 */
class CqlTaskStoreIT {
    private static final int CQL_PORT = 9042;
    private static final String KEYSPACE = "task_grid";
    private static final PartitionKey KEY = new PartitionKey("k:a.com");

    private static GenericContainer<?> scylla;
    private static CqlSession session;
    private static CqlTaskStore store;

    @BeforeAll
    static void start() {
        scylla = new GenericContainer<>("scylladb/scylla:2026.3")
            .withCommand("--smp", "1", "--memory", "512M", "--overprovisioned", "1", "--developer-mode", "1")
            .withExposedPorts(CQL_PORT)
            .waitingFor(Wait.forLogMessage(".*(Starting listening for CQL clients|init - serving).*", 1)
                .withStartupTimeout(Duration.ofMinutes(3)));
        scylla.start();
        session = CqlSession.builder()
            .addContactPoint(new InetSocketAddress(scylla.getHost(), scylla.getMappedPort(CQL_PORT)))
            .withLocalDatacenter("datacenter1")
            .withConfigLoader(DriverConfigLoader.programmaticBuilder()
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_QUORUM")
                .build())
            .build();
        session.execute("CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE
            + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");
        CqlTaskStore.schema(KEYSPACE).forEach(session::execute);
        store = CqlTaskStore.create(session, new CqlTaskStore.Settings(KEYSPACE, 3, null));
    }

    @AfterAll
    static void stop() {
        if (session != null) {
            session.close();
        }
        if (scylla != null) {
            scylla.stop();
        }
    }

    /**
     * A slice of a lane goes over buckets, skips empty slots, stops at the limit or at {@code to}.
     */
    @Test
    void readsTheHeadOfALaneAcrossBuckets() {
        for (int seq = 0; seq < 8; seq++) {
            join(store.put(KEY, new Slot(1, seq), task("t" + seq)));
        }
        join(store.remove(KEY, new Slot(1, 4)));

        assertEquals(List.of("t2", "t3", "t5", "t6"), ids(join(store.read(KEY, 1, 2, 8, 4))));
        assertEquals(List.of("t5", "t6"), ids(join(store.read(KEY, 1, 4, 7, 10))));
        assertEquals(List.of(), ids(join(store.read(KEY, 0, 0, 8, 10))), "another lane");
        assertEquals(new StoredTask(new Slot(1, 7), task("t7")), join(store.read(KEY, 1, 7, 8, 1)).getFirst());
    }

    /**
     * Release drops the buckets that are done; the slots of the bucket in progress stay.
     */
    @Test
    void releaseDropsTheBucketsThatAreDone() {
        final PartitionKey key = new PartitionKey("k:release");
        for (int seq = 0; seq < 7; seq++) {
            join(store.put(key, new Slot(0, seq), task("r" + seq)));
        }
        join(store.release(key, 0, 0, 5));

        assertEquals(List.of("r3", "r4", "r5", "r6"), ids(join(store.read(key, 0, 0, 7, 10))));
    }

    /**
     * Clear drops every slot below the bound, those of the bucket in progress too; the slots above stay.
     */
    @Test
    void clearDropsEverySlotBelowTheBound() {
        final PartitionKey key = new PartitionKey("k:clear");
        for (int seq = 0; seq < 8; seq++) {
            join(store.put(key, new Slot(0, seq), task("c" + seq)));
        }
        join(store.release(key, 0, 0, 4));
        join(store.clear(key, 0, 4, 7));

        assertEquals(List.of("c7"), ids(join(store.read(key, 0, 0, 8, 10))));
    }

    @Test
    void keepsAPayloadByReferenceAndTheMeta() {
        final PartitionKey key = new PartitionKey("k:ref");
        final Task task = new Task(new TaskId("ref"), new Blob.Ref("s3://requests/ref", 10, "h", "zstd"), Map.of("kind", "fetch"));
        join(store.put(key, new Slot(0, 0), task));

        assertEquals(task, join(store.read(key, 0, 0, 1, 1)).getFirst().task());
    }

    @Test
    void requestsOfATaskAreWrittenAndRemoved() {
        final TaskId taskId = new TaskId("t");
        final StoredRequest first = new StoredRequest(new Request(id("r1"), Map.of("reply-to", "q")), new Slot(1, 3), "h");
        final StoredRequest second = new StoredRequest(Request.of(id("r2")), new Slot(1, 3), "h");
        join(store.putRequests(KEY, taskId, List.of(first, second)));
        join(store.putRequests(KEY, taskId, List.of(new StoredRequest(first.request(), new Slot(0, 1), "h"))));

        assertEquals(List.of(new StoredRequest(first.request(), new Slot(0, 1), "h"), second), join(store.requests(KEY, taskId)));
        join(store.removeRequests(KEY, taskId, List.of(id("r1"), id("r2"))));
        assertEquals(List.of(), join(store.requests(KEY, taskId)));
    }

    private static Task task(String id) {
        return new Task(new TaskId(id), Blob.of(id.getBytes(StandardCharsets.UTF_8)), Map.of("partition-key", "a.com"));
    }

    private static RequestId id(String id) {
        return new RequestId(new ClientId("client"), new ConsumerId("0"), new ClientTaskId(id));
    }

    private static List<String> ids(List<StoredTask> tasks) {
        return tasks.stream().map(stored -> stored.task().id().value()).toList();
    }

    private static <T> T join(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }
}
