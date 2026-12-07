package io.github.deripas.taskgrid.worker.remote;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

/**
 * Architecture rules of task-grid-worker-remote, checked by the regular build ({@code make verify}).
 * <pre>
 *   grpc       NodeService, StreamChannel - adapter: protocol v1 &lt;-&gt; ports; nobody sees it
 *     ↓   ↘
 *     ↓    v1   classes generated from remote.proto; seen only by grpc
 *     ↓
 *   pool       Allocator (the pool of a kind as a state machine) over Placement (which session takes an attempt)
 *     ↓        and Ledger (attempts given to runner processes, the fence); used by the engine, not by grpc
 *     ↓
 *   port       Runners / Session (transport -&gt; engine), SessionChannel (pool -&gt; transport), PoolLoad (metrics)
 *     ↓
 *   settings   RemoteSettings, Fence - data and checks of the values
 *     ↓
 *   domain     WorkerId, RunnerHello, AttemptBounds, Load, Hrw, InlinePayload - pure types and rules
 *     ↓
 *   core       task, worker of task-grid-core (not queue, not result)
 * </pre>
 * grpc sees port and domain (not pool, not settings); port sees domain only. Every class lives in one of these
 * packages. The engine of the pools is task-grid-worker-pekko; the application registers NodeService in its gRPC
 * server. A rule gets in the way - change it here explicitly, with a reason next to it; do not work around it.
 */
@AnalyzeClasses(packages = ArchitectureTest.BASE, importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    static final String BASE = "io.github.deripas.taskgrid.worker.remote";
    private static final String CORE = "io.github.deripas.taskgrid";

    @ArchTest
    static final ArchRule LAYERS = layeredArchitecture()
        .consideringOnlyDependenciesInLayers()
        .ensureAllClassesAreContainedInArchitecture()
        .layer("grpc").definedBy(BASE + ".grpc..")
        .layer("v1").definedBy(BASE + ".v1..")
        .layer("pool").definedBy(BASE + ".pool..")
        .layer("port").definedBy(BASE + ".port..")
        .layer("settings").definedBy(BASE + ".settings..")
        .layer("domain").definedBy(BASE + ".domain..")
        .whereLayer("grpc").mayNotBeAccessedByAnyLayer()
        .whereLayer("v1").mayOnlyBeAccessedByLayers("grpc")
        .whereLayer("pool").mayNotBeAccessedByAnyLayer()
        .whereLayer("port").mayOnlyBeAccessedByLayers("pool", "grpc")
        .whereLayer("settings").mayOnlyBeAccessedByLayers("pool")
        .whereLayer("domain").mayOnlyBeAccessedByLayers("settings", "port", "pool", "grpc");

    /**
     * The state machine, the ports, the settings and the domain know neither the protocol nor gRPC: the JDK, slf4j,
     * lombok and the ports of the core they implement or call.
     */
    @ArchTest
    static final ArchRule NO_PROTOCOL = classes().that().resideInAnyPackage(
            BASE + ".pool..", BASE + ".port..", BASE + ".settings..", BASE + ".domain..")
        .should().onlyDependOnClassesThat().resideInAnyPackage(
            "java..", "org.slf4j..", "lombok..", CORE + ".task", CORE + ".worker",
            BASE + ".pool..", BASE + ".port..", BASE + ".settings..", BASE + ".domain..");

    /**
     * The domain: pure types, no logging.
     */
    @ArchTest
    static final ArchRule PURE_DOMAIN = classes().that().resideInAPackage(BASE + ".domain..")
        .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "lombok..", CORE + ".task", CORE + ".worker",
            BASE + ".domain..");

    @ArchTest
    static final ArchRule NO_CYCLES = slices().matching(BASE + ".(**)").should().beFreeOfCycles();
}
