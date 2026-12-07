package io.github.deripas.taskgrid.worker.remote.domain;

import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.Blob;
import lombok.experimental.UtilityClass;

/**
 * The payload a runner gets: only an inline one (bytes in the attempt). A payload in blob storage is not sent yet - the
 * runner does not read blob storage for its input.
 */
@UtilityClass
public class InlinePayload {
    /**
     * Why an attempt with another payload is rejected.
     */
    public static final String REQUIRED = "only inline payloads are sent to runners";

    /**
     * The inline payload of the attempt; {@code null} - another payload, the attempt cannot go to a runner.
     */
    public static Blob.Inline of(Attempt attempt) {
        return attempt.task().payload() instanceof Blob.Inline inline
            ? inline
            : null;
    }
}
