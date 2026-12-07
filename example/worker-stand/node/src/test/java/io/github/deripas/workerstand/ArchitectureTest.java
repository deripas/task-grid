package io.github.deripas.workerstand;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

/**
 * Architecture rules of the node of the worker stand, checked by the regular build ({@code make verify}).
 * <pre>
 *   app      WorkerStandApplication, WorkerStandConfiguration, LoadLifecycle - assembly: Spring, the remote worker of
 *            task-grid on the node of the node starter (Pekko cluster, gRPC server, pool metrics), adapters; nobody
 *            sees it
 *     ↓
 *   metrics  LoadMetrics - outbound adapter: the events of the generator -&gt; Micrometer
 *   cluster  ClusterResultRelay - outbound adapter: the ends of the attempts to the generator of their node over the
 *            Pekko cluster
 *   config   WorkerStandProperties - settings, data only
 *     ↓
 *   load     LoadGenerator, ports LoadEvents, ResultRelay - the use case: partitions with one attempt in progress each,
 *            attempts at a rate on the API of task-grid (task, worker)
 * </pre>
 * The adapters do not know each other. A rule gets in the way - change it here explicitly, with a reason next to it.
 */
@AnalyzeClasses(packages = ArchitectureTest.BASE, importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    static final String BASE = "io.github.deripas.workerstand";
    private static final String TASK_GRID = "io.github.deripas.taskgrid";

    @ArchTest
    static final ArchRule LAYERS = layeredArchitecture()
        .consideringOnlyDependenciesInLayers()
        .ensureAllClassesAreContainedInArchitecture()
        .layer("app").definedBy(BASE + ".app..")
        .layer("metrics").definedBy(BASE + ".metrics..")
        .layer("cluster").definedBy(BASE + ".cluster..")
        .layer("config").definedBy(BASE + ".config..")
        .layer("load").definedBy(BASE + ".load..")
        .whereLayer("app").mayNotBeAccessedByAnyLayer()
        .whereLayer("metrics").mayOnlyBeAccessedByLayers("app")
        .whereLayer("cluster").mayOnlyBeAccessedByLayers("app")
        .whereLayer("config").mayOnlyBeAccessedByLayers("app")
        .whereLayer("load").mayOnlyBeAccessedByLayers("app", "metrics", "cluster");

    /**
     * The use case: JDK, lombok, slf4j and the API of task-grid; neither frameworks nor its implementations.
     */
    @ArchTest
    static final ArchRule LOAD_DEPENDENCIES = classes().that().resideInAPackage(BASE + ".load..")
        .should().onlyDependOnClassesThat().resideInAnyPackage(
            "java..", "lombok..", "org.slf4j..",
            TASK_GRID + ".task..", TASK_GRID + ".worker",
            BASE + ".load..");

    /**
     * The node starter is wired by the assembly only.
     */
    @ArchTest
    static final ArchRule NODE_STARTER_ONLY_IN_APP = noClasses()
        .that().resideOutsideOfPackage(BASE + ".app..")
        .should().dependOnClassesThat().resideInAnyPackage(TASK_GRID + ".boot..");

    @ArchTest
    static final ArchRule NO_CYCLES = slices().matching(BASE + ".(*)..").should().beFreeOfCycles();
}
