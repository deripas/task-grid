package io.github.deripas.crawler.urlmanager.protocol;

import io.github.deripas.crawler.urlmanager.fetch.FetchOutcome;
import io.github.deripas.crawler.urlmanager.fetch.Page;
import io.github.deripas.crawler.urlmanager.v1.FetchReply;
import io.github.deripas.crawler.urlmanager.v1.Refusal;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A reply is one message in memory: a page of a known size above the limit is not read at all.
 */
class RepliesTest {
    @Test
    void pageOfAKnownSizeAboveTheLimitIsRefusedUnreadAndClosed() throws IOException {
        final AtomicBoolean closed = new AtomicBoolean();
        final ByteArrayInputStream body = new ByteArrayInputStream(new byte[100]) {
            @Override
            public void close() {
                closed.set(true);
            }
        };

        final FetchReply reply = Replies.reply("r-1", new FetchOutcome.Fetched(new Page(200, List.of(), 100, body)), 10);

        assertEquals(Refusal.Code.CODE_FAILED, reply.getRefusal().getCode());
        assertTrue(reply.getRefusal().getMessage().contains("100 bytes"), reply.getRefusal().getMessage());
        assertEquals(100, body.available(), "not read");
        assertTrue(closed.get());
    }
}
