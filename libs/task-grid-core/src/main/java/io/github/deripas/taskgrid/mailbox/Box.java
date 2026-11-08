package io.github.deripas.taskgrid.mailbox;

import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.RequestId;

import java.util.Objects;

/**
 * Address of a mailbox: a client and one of its consumers ({@link RequestId} without the id). The consumer must
 * survive a restart of its instance, otherwise the results waiting for it are taken by nobody until they expire.
 */
public record Box(
    ClientId client,
    ConsumerId consumer
) {
    public Box {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(consumer, "consumer");
    }

    public static Box of(RequestId request) {
        return new Box(request.client(), request.consumer());
    }

    public RequestId request(ClientTaskId id) {
        return new RequestId(client, consumer, id);
    }

    /**
     * The address as one string, {@code client/consumer}; see {@link #parse}.
     */
    public String key() {
        return client.value() + ClientId.SEPARATOR + consumer.value();
    }

    public static Box parse(String key) {
        final int at = key.indexOf(ClientId.SEPARATOR);
        if (at < 0) {
            throw new IllegalArgumentException("not a box key: " + key);
        }
        return new Box(new ClientId(key.substring(0, at)), new ConsumerId(key.substring(at + 1)));
    }

    @Override
    public String toString() {
        return key();
    }
}
