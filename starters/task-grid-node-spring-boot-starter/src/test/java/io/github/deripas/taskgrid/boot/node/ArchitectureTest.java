package io.github.deripas.taskgrid.boot.node;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

/**
 * Architecture rules of the node starter, checked by the regular build ({@code make verify}).
 * <pre>
 *   autoconfigure  NodeAutoConfiguration - assembly: the beans of the node from task-grid.node.*; nobody sees it
 *     ↓
 *   cluster        PekkoCluster, PekkoConfigContributor - the actor system of the node and its lifecycle (Pekko)
 *   grpc           NodeServer - gRPC server of the node: hosts the services of the application, knows none of them
 *   metrics        PoolMetrics - the load of the worker pools (PoolLoad of task-grid-worker-remote) -&gt; Micrometer
 *     ↓
 *   config         NodeProperties - settings, data only
 *   lifecycle      NodePhases - the order of the node in the lifecycle of the application
 * </pre>
 * The adapters do not know each other. A rule gets in the way - change it here explicitly, with a reason next to it.
 */
@AnalyzeClasses(packages = ArchitectureTest.BASE, importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    static final String BASE = "io.github.deripas.taskgrid.boot.node";

    @ArchTest
    static final ArchRule LAYERS = layeredArchitecture()
        .consideringOnlyDependenciesInLayers()
        .ensureAllClassesAreContainedInArchitecture()
        .layer("autoconfigure").definedBy(BASE + ".autoconfigure..")
        .layer("cluster").definedBy(BASE + ".cluster..")
        .layer("grpc").definedBy(BASE + ".grpc..")
        .layer("metrics").definedBy(BASE + ".metrics..")
        .layer("config").definedBy(BASE + ".config..")
        .layer("lifecycle").definedBy(BASE + ".lifecycle..")
        .whereLayer("autoconfigure").mayNotBeAccessedByAnyLayer()
        .whereLayer("cluster").mayOnlyBeAccessedByLayers("autoconfigure")
        .whereLayer("grpc").mayOnlyBeAccessedByLayers("autoconfigure")
        .whereLayer("metrics").mayOnlyBeAccessedByLayers("autoconfigure")
        .whereLayer("config").mayOnlyBeAccessedByLayers("autoconfigure", "cluster", "grpc")
        .whereLayer("lifecycle").mayOnlyBeAccessedByLayers("cluster", "grpc");

    /**
     * Settings are data: Spring Boot binds them, nothing else.
     */
    @ArchTest
    static final ArchRule CONFIG_DEPENDENCIES = classes().that().resideInAPackage(BASE + ".config..")
        .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "org.springframework.boot.context.properties..",
            BASE + ".config..");

    @ArchTest
    static final ArchRule LIFECYCLE_DEPENDENCIES = classes().that().resideInAPackage(BASE + ".lifecycle..")
        .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "lombok..", "org.springframework.context..",
            BASE + ".lifecycle..");

    /**
     * Auto-configuration (Spring Boot) only in the assembly; the components are plain Spring lifecycles.
     */
    @ArchTest
    static final ArchRule SPRING_BOOT_ONLY_IN_AUTOCONFIGURE_AND_CONFIG = noClasses()
        .that().resideOutsideOfPackages(BASE + ".autoconfigure..", BASE + ".config..")
        .should().dependOnClassesThat().resideInAnyPackage("org.springframework.boot..");

    @ArchTest
    static final ArchRule PEKKO_ONLY_IN_CLUSTER = noClasses()
        .that().resideOutsideOfPackage(BASE + ".cluster..")
        .should().dependOnClassesThat().resideInAnyPackage("org.apache.pekko..", "com.typesafe.config..");

    /**
     * The assembly hands the services of the application ({@code BindableService}) to the server.
     */
    @ArchTest
    static final ArchRule GRPC_ONLY_IN_GRPC_AND_AUTOCONFIGURE = noClasses()
        .that().resideOutsideOfPackages(BASE + ".grpc..", BASE + ".autoconfigure..")
        .should().dependOnClassesThat().resideInAnyPackage("io.grpc..");

    @ArchTest
    static final ArchRule MICROMETER_ONLY_IN_METRICS_AND_AUTOCONFIGURE = noClasses()
        .that().resideOutsideOfPackages(BASE + ".metrics..", BASE + ".autoconfigure..")
        .should().dependOnClassesThat().resideInAnyPackage("io.micrometer..");

    @ArchTest
    static final ArchRule NO_CYCLES = slices().matching(BASE + ".(*)..").should().beFreeOfCycles();
}
