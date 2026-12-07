package io.github.deripas.taskgrid.boot.node.cluster;

import java.util.Map;

/**
 * Settings of the actor system that depend on the deployment, from the properties of the application (the contact
 * points of a journal): paths of HOCON -> values, above {@code application.conf}. The address of the node and its
 * cluster are set by {@link PekkoCluster} itself.
 */
@FunctionalInterface
public interface PekkoConfigContributor {
    Map<String, Object> config();
}
