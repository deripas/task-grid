package io.github.deripas.taskgrid.mailbox.pekko;

import com.typesafe.config.Config;
import io.github.deripas.taskgrid.mailbox.Box;
import io.github.deripas.taskgrid.mailbox.Mailbox;
import io.github.deripas.taskgrid.mailbox.MailboxSettings;
import io.github.deripas.taskgrid.mailbox.Reply;
import io.github.deripas.taskgrid.mailbox.Reservation;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.Props;
import org.apache.pekko.cluster.sharding.typed.ClusterShardingSettings;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.Entity;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/**
 * Mailboxes of a Pekko cluster: each box is a sharded event-sourced entity ({@code BoxEntity}) on some node,
 * recovered on another one if its node is gone; any node reaches any box. A subscription is an actor on the node of
 * the subscriber; it follows its box when the box moves.
 * <p>
 * The cluster, the journal and snapshot plugins are configured by the application; settings of this library -
 * {@code task-grid.mailbox.pekko} (reference.conf). Boxes with requests are remembered entities: they start by
 * themselves after a restart of the cluster, and their requests expire.
 * <p>
 * The journal keeps light data only: a body of a result is a reference to blob storage ({@link Blob.Ref}), put
 * there by the worker side (handler-sidecar with {@code INLINE_MAX=0}). A body held inline is not stored.
 */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class PekkoMailbox implements Mailbox {
    private final ActorSystem<?> system;
    private final ClusterSharding sharding;
    private final Duration askTimeout;
    private final Duration heartbeat;

    /**
     * Starts the boxes on this node.
     */
    public static PekkoMailbox start(ActorSystem<?> system, MailboxSettings settings) {
        final Config config = system.settings().config().getConfig("task-grid.mailbox.pekko");
        final BoxEntity.Settings entity = new BoxEntity.Settings(settings, config.getInt("snapshot-every"),
            config.getDuration("idle-timeout"));
        final ClusterSharding sharding = ClusterSharding.get(system);
        sharding.init(Entity.of(BoxEntity.TYPE_KEY, context -> BoxEntity.create(context.getEntityId(), context.getShard(), entity))
            .withStopMessage(new BoxEntity.Stop())
            .withSettings(ClusterShardingSettings.create(system)
                .withRememberEntities(true)
                .withRememberEntitiesStoreMode(ClusterShardingSettings.rememberEntitiesStoreModeEventSourced())));
        return new PekkoMailbox(system, sharding, config.getDuration("ask-timeout"), config.getDuration("heartbeat"));
    }

    @Override
    public CompletionStage<Reservation> reserve(RequestId request) {
        return entity(Box.of(request)).askWithStatus(replyTo -> new BoxEntity.Reserve(request.id(), replyTo), askTimeout);
    }

    @Override
    public CompletionStage<Void> release(RequestId request) {
        return entity(Box.of(request))
            .<Done>askWithStatus(replyTo -> new BoxEntity.Release(request.id(), replyTo), askTimeout)
            .thenApply(done -> null);
    }

    @Override
    public CompletionStage<Void> put(RequestId request, TaskResult result) {
        final TaskResult light = light(request, result);
        return entity(Box.of(request))
            .<Done>askWithStatus(replyTo -> new BoxEntity.Put(request.id(), light, replyTo), askTimeout)
            .thenApply(done -> null);
    }

    /**
     * The subscriber is called on a thread of the actor system: it must not block.
     */
    @Override
    public void subscribe(
        Box box,
        int prefetch,
        Flow.Subscriber<? super Reply> subscriber
    ) {
        if (prefetch < 1) {
            throw new IllegalArgumentException("prefetch must be >= 1: " + prefetch);
        }
        system.systemActorOf(BoxSubscriber.create(entity(box), box, prefetch, subscriber, heartbeat),
            "task-grid-box-subscriber-" + UUID.randomUUID(), Props.empty());
    }

    @Override
    public CompletionStage<Void> ack(Box box, Collection<ClientTaskId> ids) {
        final List<ClientTaskId> copy = List.copyOf(ids);
        return entity(box)
            .<Done>askWithStatus(replyTo -> new BoxEntity.Ack(copy, replyTo), askTimeout)
            .thenApply(done -> null);
    }

    private EntityRef<BoxEntity.Command> entity(Box box) {
        return sharding.entityRefFor(BoxEntity.TYPE_KEY, box.key());
    }

    /**
     * A result with its body inline is a failure of the request: a misconfigured worker shows up at once, and the
     * delivery of the result does not fail (it would hold its partition): the client gets the failure as its result.
     */
    private static TaskResult light(RequestId request, TaskResult result) {
        if (!(result.body() instanceof Blob.Inline inline)) {
            return result;
        }
        log.error("Result with an inline body not stored, the request fails: request={} task={} bytes={}",
            request, result.taskId(), inline.size());
        return new TaskResult(result.taskId(), TaskStatus.FAILED, null,
            "result body of " + inline.size() + " bytes is inline; a persistent mailbox keeps references to blob storage only",
            result.meta());
    }
}
