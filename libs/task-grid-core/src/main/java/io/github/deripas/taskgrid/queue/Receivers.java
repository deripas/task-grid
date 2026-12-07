package io.github.deripas.taskgrid.queue;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.TaskResult;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * The receivers registered on a queue of this node ({@link TaskQueue#onReady}, {@link TaskQueue#onResult}) and the
 * fan-out to them, shared by the queue engines: a failing receiver does not keep the others from their attempts and
 * results.
 */
@Slf4j
public final class Receivers {
    private final List<ReadyCallback> ready = new CopyOnWriteArrayList<>();
    private final List<ResultCallback> results = new CopyOnWriteArrayList<>();

    public void onReady(ReadyCallback callback) {
        ready.add(callback);
    }

    public void onResult(ResultCallback callback) {
        results.add(callback);
    }

    /**
     * To every receiver of attempts; one that throws is logged.
     */
    public void ready(Attempt attempt) {
        for (ReadyCallback callback : ready) {
            try {
                callback.ready(attempt);
            } catch (RuntimeException e) {
                log.error("Ready callback failed: task={} attempt={}", attempt.task().id(), attempt.number(), e);
            }
        }
    }

    /**
     * To every receiver of results; completes normally when all of them did, exceptionally when any failed or threw.
     */
    public CompletionStage<Void> deliver(TaskResult result, List<Request> requests) {
        final List<CompletableFuture<Void>> stages = new ArrayList<>(results.size());
        for (ResultCallback callback : results) {
            try {
                stages.add(callback.finished(result, requests).toCompletableFuture());
            } catch (RuntimeException e) {
                stages.add(CompletableFuture.failedFuture(e));
            }
        }
        return CompletableFuture.allOf(stages.toArray(CompletableFuture[]::new));
    }
}
