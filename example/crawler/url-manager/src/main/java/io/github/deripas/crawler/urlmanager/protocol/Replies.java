package io.github.deripas.crawler.urlmanager.protocol;

import com.google.protobuf.UnsafeByteOperations;
import io.github.deripas.crawler.urlmanager.fetch.FetchOutcome;
import io.github.deripas.crawler.urlmanager.fetch.Page;
import io.github.deripas.crawler.urlmanager.v1.FetchReply;
import io.github.deripas.crawler.urlmanager.v1.Header;
import io.github.deripas.crawler.urlmanager.v1.Refusal;
import lombok.experimental.UtilityClass;

import java.io.IOException;

/**
 * Replies of the protocol {@code crawler.urlmanager.v1} ({@code FetchReply}), the same over every transport.
 */
@UtilityClass
public class Replies {
    /**
     * Content type of the messages of the protocol.
     */
    public static final String CONTENT_TYPE = "application/x-protobuf";

    /**
     * Reads the outcome into a reply; the body of a page is read out and closed. The reply is one message in memory:
     * a body above {@code maxBody} is not read, the reply is a refusal {@code CODE_FAILED}.
     *
     * @param maxBody bytes, below {@link Integer#MAX_VALUE}
     */
    public static FetchReply reply(
        String id,
        FetchOutcome outcome,
        int maxBody
    ) throws IOException {
        return switch (outcome) {
            case FetchOutcome.Fetched fetched -> page(id, fetched.page(), maxBody);
            case FetchOutcome.Failed failed -> refusal(id, Refusal.Code.CODE_FAILED, failed.error());
            case FetchOutcome.TimedOut ignored -> refusal(id, Refusal.Code.CODE_TIMEOUT, "no page within the timeout");
            case FetchOutcome.Busy ignored -> refusal(id, Refusal.Code.CODE_BUSY, "too many requests in work");
        };
    }

    public static FetchReply refusal(
        String id,
        Refusal.Code code,
        String message
    ) {
        return FetchReply.newBuilder()
            .setRequestId(id)
            .setRefusal(Refusal.newBuilder().setCode(code).setMessage(message == null ? "" : message))
            .build();
    }

    /**
     * The body is read up to one byte above the limit: a stream of unknown size (-1) is bounded the same way.
     */
    private static FetchReply page(
        String id,
        Page page,
        int maxBody
    ) throws IOException {
        try (page) {
            if (page.bodySize() > maxBody) {
                return tooLarge(id, page.bodySize() + " bytes", maxBody);
            }
            final byte[] body = page.body().readNBytes(maxBody + 1);
            if (body.length > maxBody) {
                return tooLarge(id, "more than " + maxBody + " bytes", maxBody);
            }
            return FetchReply.newBuilder()
                .setRequestId(id)
                .setPage(io.github.deripas.crawler.urlmanager.v1.Page.newBuilder()
                    .setStatus(page.status())
                    .addAllHeaders(page.headers().stream()
                        .map(h -> Header.newBuilder().setName(h.name()).setValue(h.value()).build())
                        .toList())
                    // the array is not shared: no second copy of the body
                    .setBody(UnsafeByteOperations.unsafeWrap(body)))
                .build();
        }
    }

    private static FetchReply tooLarge(
        String id,
        String size,
        int maxBody
    ) {
        return refusal(id, Refusal.Code.CODE_FAILED, "the page body (" + size + ") is above the limit of a reply, " + maxBody
            + " bytes: POST /fetch streams it");
    }
}
