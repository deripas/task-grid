package io.github.deripas.crawler.urlmanager.fetch;

import io.github.deripas.taskgrid.queue.TaskQueue;
import io.github.deripas.taskgrid.task.Attempt;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.TaskId;
import io.github.deripas.taskgrid.task.TaskResult;
import io.github.deripas.taskgrid.task.TaskStatus;
import io.github.deripas.taskgrid.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FetchServiceTest {
    private static final ClientId CLIENT = new ClientId("test");
    private static final Duration WAIT = Duration.ofSeconds(5);

    private LocalFetch fetch;

    @AfterEach
    void stop() {
        if (fetch != null) {
            fetch.close();
        }
    }

    @Test
    void pageOfTheHandlerIsFetched() throws IOException {
        fetch = new LocalFetch(attempt -> Blob.of(("page of " + LocalFetch.url(attempt)).getBytes(StandardCharsets.UTF_8)), noBlobs());

        final FetchOutcome outcome = fetch.service().fetch(CLIENT, PageUrl.parse("https://Example.com/a"), WAIT);

        assertEquals("page of https://Example.com/a", LocalFetch.text(assertInstanceOf(FetchOutcome.Fetched.class, outcome).page()));
        final Attempt attempt = fetch.attempts().getFirst();
        assertEquals(FetchService.KIND.value(), attempt.task().meta().get(Worker.KIND));
        assertEquals("example.com", attempt.task().meta().get(TaskQueue.PARTITION_KEY));
        assertEquals("example.com", attempt.task().meta().get(Worker.AFFINITY_KEY));
    }

    @Test
    void referenceIsReadFromBlobStorage() throws IOException {
        final Blob.Ref ref = new Blob.Ref("s3://results/t/1", 5, "hash", "zstd");
        fetch = new LocalFetch(attempt -> ref, stored -> {
            assertEquals(ref, stored);
            return new ByteArrayInputStream("large".getBytes(StandardCharsets.UTF_8));
        });

        final FetchOutcome outcome = fetch.service().fetch(CLIENT, PageUrl.parse("https://example.com/sitemap.xml"), WAIT);

        assertEquals("large", LocalFetch.text(assertInstanceOf(FetchOutcome.Fetched.class, outcome).page()));
    }

    @Test
    void failureOfTheHandlerFailsTheFetch() throws IOException {
        fetch = new LocalFetch(attempt -> {
            throw new IllegalStateException("site unreachable");
        }, noBlobs());

        final FetchOutcome outcome = fetch.service().fetch(CLIENT, PageUrl.parse("https://example.com/"), WAIT);

        final String error = assertInstanceOf(FetchOutcome.Failed.class, outcome).error();
        assertTrue(error.contains("site unreachable"), error);
    }

    @Test
    void noResultWithinTheTimeout() throws IOException {
        fetch = new LocalFetch(attempt -> {
            Thread.sleep(2_000);
            return Blob.of(new byte[0]);
        }, noBlobs());

        final FetchOutcome outcome = fetch.service().fetch(CLIENT, PageUrl.parse("https://example.com/"), Duration.ofMillis(100));

        assertInstanceOf(FetchOutcome.TimedOut.class, outcome);
    }

    /**
     * The box of the client holds its requests until their results are taken: a request that timed out still counts.
     */
    @Test
    void fullBoxRefusesTheFetchUntilAResultIsTaken() throws Exception {
        final CountDownLatch release = new CountDownLatch(1);
        fetch = new LocalFetch(attempt -> {
            if (LocalFetch.url(attempt).contains("a.com")) {
                release.await();
            }
            return Blob.of("page".getBytes(StandardCharsets.UTF_8));
        }, noBlobs(), 1);

        final Duration brief = Duration.ofMillis(100);
        assertInstanceOf(FetchOutcome.TimedOut.class, fetch.service().fetch(CLIENT, PageUrl.parse("https://a.com/"), brief));
        assertInstanceOf(FetchOutcome.Busy.class, fetch.service().fetch(CLIENT, PageUrl.parse("https://b.com/"), WAIT));
        assertInstanceOf(FetchOutcome.Fetched.class, fetch.service().fetch(new ClientId("other"), PageUrl.parse("https://b.com/"), WAIT),
            "another client has a box of its own");

        release.countDown();
        final long deadline = System.nanoTime() + WAIT.toNanos();
        FetchOutcome outcome = fetch.service().fetch(CLIENT, PageUrl.parse("https://b.com/"), WAIT);
        while (outcome instanceof FetchOutcome.Busy && System.nanoTime() < deadline) {
            Thread.sleep(20);
            outcome = fetch.service().fetch(CLIENT, PageUrl.parse("https://b.com/"), WAIT);
        }
        assertInstanceOf(FetchOutcome.Fetched.class, outcome);
    }

    /**
     * The stream of a blob is a connection of the pool of the storage: a result that cannot be read closes it.
     */
    @Test
    void streamOfAResultThatCannotBeReadIsClosed() {
        final AtomicBoolean closed = new AtomicBoolean();
        final BlobReader blobs = ref -> new ByteArrayInputStream(new byte[] {1, 2, 3}) {
            @Override
            public void close() {
                closed.set(true);
            }
        };
        final PageCodec broken = new PageCodec() {
            @Override
            public byte[] request(PageUrl url) {
                return new byte[0];
            }

            @Override
            public Page page(InputStream result) throws IOException {
                throw new IOException("not a page");
            }
        };
        final FetchService service = new FetchService(null, broken, blobs);
        final TaskResult done = new TaskResult(new TaskId("t"), TaskStatus.DONE, new Blob.Ref("s3://results/t", 3, "h", null), null,
            Map.of());

        assertThrows(IOException.class, () -> service.outcome(done));
        assertTrue(closed.get(), "the stream of the blob is closed");
    }

    private static BlobReader noBlobs() {
        return ref -> {
            throw new IOException("no blobs in this test");
        };
    }
}
