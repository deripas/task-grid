package io.github.deripas.taskgrid.queue.memory;

import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.store.Slot;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.queue.store.TaskStore;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * {@link TaskStore} in memory: of {@link MemoryTaskQueue}, and of tests of other engines. Every stage is complete
 * when returned. Thread-safe.
 */
public final class MemoryTaskStore implements TaskStore {
    private final Map<LaneKey, NavigableMap<Long, Task>> lanes = new HashMap<>();
    private final Map<TaskKey, Map<RequestId, StoredRequest>> requests = new HashMap<>();

    @Override
    public synchronized CompletionStage<Void> put(
        PartitionKey partition,
        Slot slot,
        Task task
    ) {
        lanes.computeIfAbsent(new LaneKey(partition, slot.lane()), k -> new TreeMap<>()).put(slot.seq(), task);
        return done();
    }

    @Override
    public synchronized CompletionStage<List<StoredTask>> read(
        PartitionKey partition,
        int lane,
        long from,
        long to,
        int limit
    ) {
        final NavigableMap<Long, Task> tasks = lanes.getOrDefault(new LaneKey(partition, lane), new TreeMap<>());
        final List<StoredTask> read = new ArrayList<>();
        for (Map.Entry<Long, Task> entry : tasks.subMap(from, true, to, false).entrySet()) {
            if (read.size() == limit) {
                break;
            }
            read.add(new StoredTask(new Slot(lane, entry.getKey()), entry.getValue()));
        }
        return CompletableFuture.completedFuture(read);
    }

    @Override
    public synchronized CompletionStage<Void> remove(PartitionKey partition, Slot slot) {
        final LaneKey key = new LaneKey(partition, slot.lane());
        final NavigableMap<Long, Task> tasks = lanes.get(key);
        if (tasks != null) {
            tasks.remove(slot.seq());
            dropIfEmpty(key, tasks);
        }
        return done();
    }

    @Override
    public synchronized CompletionStage<Void> release(
        PartitionKey partition,
        int lane,
        long from,
        long to
    ) {
        final LaneKey key = new LaneKey(partition, lane);
        final NavigableMap<Long, Task> tasks = lanes.get(key);
        if (tasks != null) {
            tasks.subMap(from, true, to, false).clear();
            dropIfEmpty(key, tasks);
        }
        return done();
    }

    /**
     * The same as {@link #release}: nothing is deferred here.
     */
    @Override
    public synchronized CompletionStage<Void> clear(
        PartitionKey partition,
        int lane,
        long from,
        long to
    ) {
        return release(partition, lane, from, to);
    }

    @Override
    public synchronized CompletionStage<List<StoredRequest>> requests(PartitionKey partition, TaskId taskId) {
        final Map<RequestId, StoredRequest> written = requests.getOrDefault(new TaskKey(partition, taskId), Map.of());
        return CompletableFuture.completedFuture(List.copyOf(written.values()));
    }

    @Override
    public synchronized CompletionStage<Void> putRequests(
        PartitionKey partition,
        TaskId taskId,
        Collection<StoredRequest> written
    ) {
        if (!written.isEmpty()) {
            final Map<RequestId, StoredRequest> rows = requests.computeIfAbsent(new TaskKey(partition, taskId), k -> new LinkedHashMap<>());
            written.forEach(request -> rows.put(request.request().id(), request));
        }
        return done();
    }

    @Override
    public synchronized CompletionStage<Void> removeRequests(
        PartitionKey partition,
        TaskId taskId,
        Collection<RequestId> ids
    ) {
        final TaskKey key = new TaskKey(partition, taskId);
        final Map<RequestId, StoredRequest> rows = requests.get(key);
        if (rows != null) {
            ids.forEach(rows::remove);
            if (rows.isEmpty()) {
                requests.remove(key);
            }
        }
        return done();
    }

    /**
     * Tasks and requests kept: nothing - every slot released, every request removed.
     */
    public synchronized boolean isEmpty() {
        return lanes.isEmpty() && requests.isEmpty();
    }

    private void dropIfEmpty(LaneKey key, NavigableMap<Long, Task> tasks) {
        if (tasks.isEmpty()) {
            lanes.remove(key);
        }
    }

    private static CompletionStage<Void> done() {
        return CompletableFuture.completedFuture(null);
    }

    private record LaneKey(
        PartitionKey partition,
        int lane
    ) {
    }

    private record TaskKey(
        PartitionKey partition,
        TaskId taskId
    ) {
    }
}
