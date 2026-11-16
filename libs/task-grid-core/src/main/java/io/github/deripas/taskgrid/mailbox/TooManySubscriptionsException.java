package io.github.deripas.taskgrid.mailbox;

/**
 * Ends a subscription at once: its box has {@link MailboxSettings#subscriptions} subscriptions already.
 */
public final class TooManySubscriptionsException extends RuntimeException {
    public TooManySubscriptionsException(Box box, int limit) {
        super("box " + box + " has " + limit + " subscriptions already");
    }
}
