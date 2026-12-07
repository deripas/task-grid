package io.github.deripas.taskgrid.queue.partition;

import io.github.deripas.taskgrid.queue.PartitionKey;
import io.github.deripas.taskgrid.queue.store.StoredRequest;
import io.github.deripas.taskgrid.queue.store.StoredTask;
import io.github.deripas.taskgrid.queue.store.TaskStore;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.TaskId;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * The {@link TaskStore} side of one {@link Partition}: the reads and writes its decisions need, in the order they need
 * them - the same for every engine (in memory, Pekko). The engine runs the steps around its own persistence of the
 * events and applies what they give to the partition on its own thread; nothing here touches the partition.
 * <ul>
 *   <li>A submission: {@link #requests} of the task, the partition decides; {@link #prepare}; the events persisted and
 *   applied; {@link #commit}.</li>
 *   <li>A final result: {@link #recipients}; the result delivered; the events persisted and applied;
 *   {@link #delivered}.</li>
 *   <li>{@link #read} for {@link Partition#need}, {@link #release} and {@link #clear} for {@link Partition#release}
 *   and {@link Partition#clear}.</li>
 * </ul>
 */
@RequiredArgsConstructor
public final class PartitionStore {
    private final TaskStore store;
    /**
     * The partition in the store.
     */
    private final PartitionKey partition;

    /**
     * The requests written for the task, stale ones too: for {@link Partition#submit}.
     */
    public CompletionStage<List<StoredRequest>> requests(TaskId taskId) {
        return store.requests(partition, taskId);
    }

    /**
     * Before the events of the submission: its stale requests removed, the slot of the previous move removed, its task
     * written into its slot.
     */
    public CompletionStage<Void> prepare(TaskId taskId, Submission submission) {
        return removeRequests(taskId, submission.stale())
            .thenCompose(ignored -> submission.previous() == null
                ? done()
                : store.remove(partition, submission.previous()))
            .thenCompose(ignored -> submission.put() == null
                ? done()
                : store.put(partition, submission.put().slot(), submission.put().task()));
    }

    /**
     * After the events of the submission are persisted and applied: its requests written, then the slot its task left
     * removed.
     */
    public CompletionStage<Void> commit(TaskId taskId, Submission submission) {
        final CompletionStage<Void> written = submission.requests().isEmpty()
            ? done()
            : store.putRequests(partition, taskId, submission.requests());
        return written.thenCompose(ignored -> submission.moved() == null
            ? done()
            : store.remove(partition, submission.moved()));
    }

    /**
     * The requests a final result goes to: those written for the task in its slot (others are stale).
     */
    public CompletionStage<List<StoredRequest>> recipients(Step.Finished finished) {
        return store.requests(partition, finished.result().taskId())
            .thenApply(written -> written.stream()
                .filter(request -> request.slot().equals(finished.slot()))
                .toList());
    }

    /**
     * After the end of the task is persisted: the requests its result went to removed.
     */
    public CompletionStage<Void> delivered(TaskId taskId, List<StoredRequest> recipients) {
        return removeRequests(taskId, recipients.stream().map(request -> request.request().id()).toList());
    }

    public CompletionStage<List<StoredTask>> read(Read read) {
        return store.read(partition, read.lane(), read.from(), read.to(), read.limit());
    }

    public CompletionStage<Void> release(Release release) {
        return store.release(partition, release.lane(), release.from(), release.to());
    }

    public CompletionStage<Void> clear(Release clear) {
        return store.clear(partition, clear.lane(), clear.from(), clear.to());
    }

    private CompletionStage<Void> removeRequests(TaskId taskId, List<RequestId> requests) {
        return requests.isEmpty()
            ? done()
            : store.removeRequests(partition, taskId, requests);
    }

    private static CompletionStage<Void> done() {
        return CompletableFuture.completedFuture(null);
    }
}
