package io.github.deripas.taskgrid.store.cql;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

/**
 * Architecture rules of task-grid-store-cql, checked by the regular build ({@code make verify}).
 * <pre>
 *   cql    CqlTaskStore - adapter: ScyllaDB / Cassandra (java-driver-core) &lt;-&gt; TaskStore of task-grid-core
 *     ↓
 *   core   queue.store, queue, task of task-grid-core
 * </pre>
 * No Spring, no Pekko: the application gives the session (e.g. the one of the journal plugin) and creates the tables.
 * A rule gets in the way - change it here explicitly, with a reason next to it; do not work around it.
 */
@AnalyzeClasses(packages = ArchitectureTest.BASE, importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    static final String BASE = "io.github.deripas.taskgrid.store.cql";
    private static final String CORE = "io.github.deripas.taskgrid";

    @ArchTest
    static final ArchRule ADAPTER_DEPENDENCIES = classes().should().onlyDependOnClassesThat().resideInAnyPackage(
        "java..", "org.slf4j..", "lombok..", "com.datastax.oss.driver.api..",
        CORE + ".queue.store", CORE + ".queue", CORE + ".task", BASE);
}
