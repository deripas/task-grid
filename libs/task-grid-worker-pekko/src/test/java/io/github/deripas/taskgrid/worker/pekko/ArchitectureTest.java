package io.github.deripas.taskgrid.worker.pekko;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/**
 * Architecture rules of task-grid-worker-pekko, checked by the regular build ({@code make verify}).
 * <pre>
 *   pekko   PekkoRemoteWorker (ports Worker, Runners, PoolLoad), NodePool (the pool of a kind on this node: its
 *           sessions, the directory of the kind in Distributed Data, offers to the pools of other nodes); pure parts
 *           without actors: Directory (this node's view of the directory), Router (where an attempt goes), Balancer
 *           (when a session moves)
 *     ↓
 *   remote  pool (Allocator), port, settings, domain of task-grid-worker-remote - not its protocol, not gRPC
 *     ↓
 *   core    task, worker of task-grid-core
 * </pre>
 * Jackson for the types of the core - task-grid-pekko-core. The application creates the actor system (cluster) and
 * registers NodeService of task-grid-worker-remote in its gRPC server.
 * A rule gets in the way - change it here explicitly, with a reason next to it; do not work around it.
 */
@AnalyzeClasses(packages = ArchitectureTest.BASE, importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    static final String BASE = "io.github.deripas.taskgrid.worker.pekko";
    private static final String CORE = "io.github.deripas.taskgrid";
    private static final String REMOTE = CORE + ".worker.remote";

    @ArchTest
    static final ArchRule ENGINE_DEPENDENCIES = classes().that().resideInAPackage(BASE)
        .should().onlyDependOnClassesThat().resideInAnyPackage(
            "java..", "org.slf4j..", "lombok..", "org.apache.pekko..", "com.typesafe.config..", "scala..",
            CORE + ".task", CORE + ".worker", REMOTE + ".pool", REMOTE + ".port", REMOTE + ".settings", REMOTE + ".domain", BASE);

    /**
     * The pure parts of the pool know no actors: they are tested without a cluster.
     */
    @ArchTest
    static final ArchRule PURE_ROUTING = noClasses().that().haveSimpleNameStartingWith("Router")
        .or().haveSimpleNameStartingWith("Balancer")
        .should().dependOnClassesThat().resideInAnyPackage("org.apache.pekko..", "com.typesafe.config..");

    @ArchTest
    static final ArchRule NO_JACKSON = noClasses().should().dependOnClassesThat().resideInAnyPackage("com.fasterxml.jackson..");
}
