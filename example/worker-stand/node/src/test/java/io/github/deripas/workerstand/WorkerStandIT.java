package io.github.deripas.workerstand;

import com.github.dockerjava.api.DockerClient;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ComposeContainer;
import org.testcontainers.containers.ContainerState;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The docker-compose worker stand ({@code example/worker-stand}) under the load of its generators, shaped as the
 * production kinds: fetch (HRW, few large runners), js, page-speed (many small runners). Failures under load:
 * <ul>
 *   <li>a fetch pod cut off the network for a while - its runner runs on, its session is lost: its attempts come back
 *   to the queue as RETRY only after their window, its late results are ignored;</li>
 *   <li>a page-speed runner killed - its handler calls end with it, its attempts come back as RETRY after their
 *   window;</li>
 *   <li>a node stopped - its sessions come to the others.</li>
 * </ul>
 * Then the calls logged by all the echo handlers (one host clock): two attempts of one partition never ran at the
 * same time. Builds the images and needs Docker with {@code docker compose}; run by {@code make worker-stand-it}, not
 * by {@code make it}.
 */
class WorkerStandIT {
    private static final Duration START = Duration.ofMinutes(5);
    private static final Duration WAIT = Duration.ofSeconds(120);
    private static final int HTTP_PORT = 8080;
    /**
     * Kind -> runners and CAPACITY of each (compose.yaml).
     */
    private static final Map<String, int[]> KINDS = Map.of(
        "fetch", new int[] {2, 16},
        "js", new int[] {3, 4},
        "page-speed", new int[] {5, 2});
    /**
     * Longer than the keepalive of the node and the runner (10 s + 5 s): the session is lost on both ends.
     */
    private static final Duration CUT = Duration.ofSeconds(30);
    private static final Pattern CALL = Pattern.compile(
        "INFO call partition=(\\S+) task=(\\S+) attempt=(\\S+) start=(\\d+) end=(\\d+) cancelled=(\\S+)");
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Test
    void attemptsOfAPartitionNeverOverlapThroughFailures() throws Exception {
        try (ComposeContainer stand = stand()) {
            stand.start();
            final List<String> all = List.of("node-1", "node-2", "node-3");
            await("every kind has results", () -> KINDS.keySet().stream().allMatch(kind -> sum(stand, all, results(kind, "DONE")) > 0));
            await("the sessions spread over the nodes", () -> KINDS.keySet().stream().allMatch(kind -> spread(stand, all, kind, 0)));

            cut(stand, "echo-fetch-1", CUT);
            await("the attempts of the cut fetch runner come back as RETRY", () -> sum(stand, all, results("fetch", "RETRY")) > 0);

            kill(stand, "runner-page-speed-1");
            await("the killed runner is gone", () -> sum(stand, all, capacity("page-speed")) == 4 * 2);
            // its calls in progress end with it (cancelled); with none - nothing to come back
            if (calls(stand).stream().anyMatch(call -> call.cancelled() && call.partition().startsWith("page-speed/"))) {
                await("its attempts come back as RETRY after their window (about 50 s)",
                    () -> sum(stand, all, results("page-speed", "RETRY")) > 0);
            }

            stop(stand, "node-2");
            final List<String> left = List.of("node-1", "node-3");
            await("the sessions of the stopped node come to the others",
                () -> KINDS.keySet().stream().allMatch(kind -> spread(stand, left, kind, "page-speed".equals(kind) ? 1 : 0)));
            final Map<String, Double> done = new HashMap<>();
            KINDS.keySet().forEach(kind -> done.put(kind, sum(stand, left, results(kind, "DONE"))));
            await("results go on",
                () -> KINDS.keySet().stream().allMatch(kind -> sum(stand, left, results(kind, "DONE")) > done.get(kind) + 3));

            for (String kind : KINDS.keySet()) {
                assertEquals(0, sum(stand, left, results(kind, "FAILED")), kind + ": failed results");
                assertEquals(0, sum(stand, left, attempts(kind, "rejected")), kind + ": rejected attempts");
            }
            final List<Call> calls = calls(stand);
            System.out.printf("Stand: calls=%d partitions=%d cancelled=%d retried=%s late=%s%n", calls.size(),
                calls.stream().map(Call::partition).distinct().count(), calls.stream().filter(Call::cancelled).count(),
                sumByKind(stand, left, kind -> results(kind, "RETRY")), sumByKind(stand, left, kind -> late(kind)));
            assertNoOverlap(calls);
        }
    }

    private static ComposeContainer stand() {
        final File compose = new File(System.getProperty("stand.dir", ".."), "compose.yaml");
        final ComposeContainer stand = new ComposeContainer(compose)
            .withBuild(true)
            .withStartupTimeout(START);
        // a node starts when it is up in the cluster, and the cluster starts with all three (min-members)
        for (int i = 1; i <= 3; i++) {
            stand.withExposedService(instance("node-" + i), HTTP_PORT, Wait.forLogMessage(".*Started WorkerStandApplication.*", 1));
        }
        KINDS.forEach((kind, shape) -> {
            for (int i = 1; i <= shape[0]; i++) {
                stand.waitingFor(instance("runner-" + kind + "-" + i), Wait.forLogMessage(".*session open.*", 1));
            }
        });
        return stand;
    }

    /**
     * Two calls of one partition never overlap: each starts after the previous one ended.
     */
    private static void assertNoOverlap(List<Call> calls) {
        assertTrue(calls.size() > 100, "calls logged: " + calls.size());
        final Map<String, List<Call>> byPartition = new HashMap<>();
        calls.forEach(call -> byPartition.computeIfAbsent(call.partition(), p -> new ArrayList<>()).add(call));
        final List<String> overlaps = new ArrayList<>();
        byPartition.values().forEach(list -> {
            list.sort(Comparator.comparingLong(Call::start));
            for (int i = 1; i < list.size(); i++) {
                if (list.get(i).start() < list.get(i - 1).end()) {
                    overlaps.add(list.get(i - 1) + " and " + list.get(i));
                }
            }
        });
        assertEquals(List.of(), overlaps, "attempts of a partition at the same time");
    }

    /**
     * The calls logged by the echo handlers.
     */
    private static List<Call> calls(ComposeContainer stand) {
        final List<Call> calls = new ArrayList<>();
        KINDS.forEach((kind, shape) -> {
            for (int i = 1; i <= shape[0]; i++) {
                final String logs = container(stand, "echo-" + kind + "-" + i).getLogs();
                final Matcher matcher = CALL.matcher(logs);
                while (matcher.find()) {
                    calls.add(new Call(matcher.group(1), matcher.group(2), matcher.group(3), Long.parseLong(matcher.group(4)),
                        Long.parseLong(matcher.group(5)), Boolean.parseBoolean(matcher.group(6))));
                }
            }
        });
        return calls;
    }

    /**
     * All the sessions of the kind are on the nodes ({@code lost} runners fewer), no node has more than one runner
     * more than another.
     */
    private static boolean spread(
        ComposeContainer stand,
        List<String> nodes,
        String kind,
        int lost
    ) {
        final int[] shape = KINDS.get(kind);
        final List<Double> parts = nodes.stream().map(node -> scrape(stand, node, capacity(kind))).toList();
        final double max = parts.stream().mapToDouble(Double::doubleValue).max().orElse(0);
        final double min = parts.stream().mapToDouble(Double::doubleValue).min().orElse(0);
        return parts.stream().mapToDouble(Double::doubleValue).sum() == (shape[0] - lost) * shape[1] && max - min <= shape[1];
    }

    private static String capacity(String kind) {
        return "task_grid_worker_capacity{kind=\"" + kind + "\"}";
    }

    private static String results(String kind, String status) {
        return "worker_stand_results_total{kind=\"" + kind + "\",status=\"" + status + "\"}";
    }

    private static String late(String kind) {
        return "worker_stand_late_results_total{kind=\"" + kind + "\",status=\"DONE\"}";
    }

    private static Map<String, Double> sumByKind(
        ComposeContainer stand,
        List<String> nodes,
        Function<String, String> series
    ) {
        final Map<String, Double> sums = new TreeMap<>();
        KINDS.keySet().forEach(kind -> sums.put(kind, sum(stand, nodes, series.apply(kind))));
        return sums;
    }

    private static String attempts(String kind, String outcome) {
        return "worker_stand_attempts_total{kind=\"" + kind + "\",outcome=\"" + outcome + "\"}";
    }

    private static double sum(
        ComposeContainer stand,
        List<String> nodes,
        String series
    ) {
        return nodes.stream().mapToDouble(node -> scrape(stand, node, series)).sum();
    }

    /**
     * The value of a series on a node; absent, or the node stopped - 0.
     */
    private static double scrape(
        ComposeContainer stand,
        String node,
        String series
    ) {
        final String instance = instance(node);
        final URI uri = URI.create("http://" + stand.getServiceHost(instance, HTTP_PORT) + ":" + stand.getServicePort(instance, HTTP_PORT)
            + "/actuator/prometheus");
        try {
            final String body = HTTP.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString()).body();
            return body.lines()
                .filter(line -> line.startsWith(series + " "))
                .mapToDouble(line -> Double.parseDouble(line.substring(series.length() + 1).trim()))
                .findFirst()
                .orElse(0);
        } catch (IOException e) {
            return 0;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /**
     * Cuts the pod of the container (its runner shares the network) off its networks for a while: the processes run
     * on, the sessions break.
     */
    private static void cut(
        ComposeContainer stand,
        String service,
        Duration duration
    ) throws InterruptedException {
        final ContainerState container = container(stand, service);
        final DockerClient docker = DockerClientFactory.instance().client();
        final List<String> networks = List.copyOf(container.getContainerInfo().getNetworkSettings().getNetworks().keySet());
        networks.forEach(network -> docker.disconnectFromNetworkCmd().withNetworkId(network).withContainerId(container.getContainerId())
            .exec());
        Thread.sleep(duration.toMillis());
        networks.forEach(network -> docker.connectToNetworkCmd().withNetworkId(network).withContainerId(container.getContainerId())
            .exec());
    }

    private static void kill(ComposeContainer stand, String service) {
        DockerClientFactory.instance().client().killContainerCmd(container(stand, service).getContainerId()).exec();
    }

    private static void stop(ComposeContainer stand, String service) {
        DockerClientFactory.instance().client().stopContainerCmd(container(stand, service).getContainerId()).withTimeout(30).exec();
    }

    private static ContainerState container(ComposeContainer stand, String service) {
        return stand.getContainerByServiceName(instance(service))
            .orElseThrow(() -> new AssertionError("no service " + service));
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("not within " + WAIT + ": " + what);
            }
            Thread.sleep(500);
        }
    }

    /**
     * The first container of a service, as compose names it.
     */
    private static String instance(String service) {
        return service + "-1";
    }

    /**
     * A call of an echo handler, unix nanoseconds of the host clock.
     */
    private record Call(
        String partition,
        String task,
        String attempt,
        long start,
        long end,
        boolean cancelled
    ) {
    }
}
