package io.github.deripas.taskgrid.worker.pekko;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import lombok.experimental.UtilityClass;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.cluster.MemberStatus;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.Join;

import java.time.Duration;
import java.util.stream.StreamSupport;

/**
 * Nodes of a cluster for the tests, in one JVM. Every message is serialized, also the local ones: what goes between
 * nodes must. The directory spreads within a fraction of a second.
 */
@UtilityClass
class TestCluster {
    /**
     * The first node, joining itself.
     */
    static ActorTestKit start(String name) {
        final ActorTestKit testKit = ActorTestKit.create(name, config());
        final Cluster cluster = Cluster.get(testKit.system());
        cluster.manager().tell(Join.create(cluster.selfMember().address()));
        return testKit;
    }

    /**
     * Another node, joining the cluster of {@code seed}; returns once both see it up.
     */
    static ActorTestKit join(ActorTestKit seed) throws InterruptedException {
        final ActorTestKit testKit = ActorTestKit.create(seed.system().name(), config());
        final Cluster cluster = Cluster.get(testKit.system());
        cluster.manager().tell(Join.create(Cluster.get(seed.system()).selfMember().address()));
        final long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (up(seed) < 2 || up(testKit) < 2) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("the node did not join");
            }
            Thread.sleep(50);
        }
        return testKit;
    }

    private static long up(ActorTestKit testKit) {
        return StreamSupport.stream(Cluster.get(testKit.system()).state().getMembers().spliterator(), false)
            .filter(member -> member.status() == MemberStatus.up())
            .count();
    }

    private static Config config() {
        return ConfigFactory.parseString("""
                pekko.actor.provider = cluster
                pekko.remote.artery.canonical.hostname = 127.0.0.1
                pekko.remote.artery.canonical.port = 0
                pekko.loggers = ["org.apache.pekko.event.slf4j.Slf4jLogger"]
                pekko.logging-filter = "org.apache.pekko.event.slf4j.Slf4jLoggingFilter"
                pekko.actor.serialize-messages = on
                pekko.cluster.jmx.multi-mbeans-in-same-jvm = on
                pekko.log-dead-letters = off
                pekko.cluster.sharding.entity-restart-backoff = 100ms
                pekko.cluster.distributed-data.gossip-interval = 100ms
                pekko.cluster.distributed-data.notify-subscribers-interval = 50ms
                task-grid.worker.pekko.load-interval = 100ms
                task-grid.worker.pekko.ask-margin = 200ms
                task-grid.worker.pekko.idle-timeout = 1s
                """)
            .withFallback(ConfigFactory.load());
    }
}
