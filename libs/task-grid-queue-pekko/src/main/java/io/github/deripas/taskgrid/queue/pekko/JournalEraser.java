package io.github.deripas.taskgrid.queue.pekko;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.actor.NoSerializationVerificationNeeded;
import org.apache.pekko.actor.Props;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.persistence.AbstractPersistentActor;
import org.apache.pekko.persistence.DeleteMessagesFailure;
import org.apache.pekko.persistence.DeleteMessagesSuccess;
import org.apache.pekko.persistence.DeleteSnapshotFailure;
import org.apache.pekko.persistence.DeleteSnapshotSuccess;
import org.apache.pekko.persistence.DeleteSnapshotsFailure;
import org.apache.pekko.persistence.DeleteSnapshotsSuccess;
import org.apache.pekko.persistence.Recovery;
import org.apache.pekko.persistence.RecoveryCompleted;
import org.apache.pekko.persistence.SnapshotSelectionCriteria;

/**
 * Erases the journal of an entity up to a sequence number, the snapshot at that number being the last thing written
 * before: the older snapshots first, then the events, then that snapshot - so that an erasure stopped half way leaves
 * a journal that recovers the same state (the snapshot, or nothing at all). The highest sequence number stays in the
 * journal (Pekko keeps it after a deletion).
 * <p>
 * A classic persistent actor with the persistence id of the entity: the typed API has no effect that deletes on demand,
 * only the retention by snapshot count. It neither replays nor writes events; it answers {@link Result} and stops.
 */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
final class JournalEraser extends AbstractPersistentActor {
    /**
     * The answer of the eraser.
     *
     * @param error {@code null} - erased
     */
    record Result(Throwable error) implements NoSerializationVerificationNeeded {
    }

    private final String persistenceId;
    private final long to;
    private final ActorRef<Result> replyTo;

    /**
     * @param to the sequence number of the last event, with a snapshot taken at it
     */
    static Props props(
        String persistenceId,
        long to,
        ActorRef<Result> replyTo
    ) {
        return Props.create(JournalEraser.class, () -> new JournalEraser(persistenceId, to, replyTo));
    }

    @Override
    public String persistenceId() {
        return persistenceId;
    }

    /**
     * Nothing replayed; the journal still tells the highest sequence number.
     */
    @Override
    public Recovery recovery() {
        return Recovery.none();
    }

    @Override
    public Receive createReceiveRecover() {
        return receiveBuilder()
            .match(RecoveryCompleted.class, recovered -> deleteSnapshots(SnapshotSelectionCriteria.create(to - 1, Long.MAX_VALUE)))
            .build();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
            .match(DeleteSnapshotsSuccess.class, deleted -> deleteMessages(to))
            .match(DeleteMessagesSuccess.class, deleted -> deleteSnapshot(to))
            .match(DeleteSnapshotSuccess.class, deleted -> finish(null))
            .match(DeleteSnapshotsFailure.class, failed -> finish(failed.cause()))
            .match(DeleteMessagesFailure.class, failed -> finish(failed.cause()))
            .match(DeleteSnapshotFailure.class, failed -> finish(failed.cause()))
            .build();
    }

    private void finish(Throwable error) {
        if (error != null) {
            log.warn("Journal not erased: persistence_id={} to={} error={}", persistenceId, to, error.toString());
        }
        replyTo.tell(new Result(error));
        getContext().stop(getSelf());
    }
}
