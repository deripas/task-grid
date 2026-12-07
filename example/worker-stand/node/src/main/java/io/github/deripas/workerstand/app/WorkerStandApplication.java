package io.github.deripas.workerstand.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * A node of the worker stand: the pools of runners in a Pekko cluster under the load of a generator.
 * Components are not scanned: {@link WorkerStandConfiguration} assembles them.
 */
@SpringBootApplication
public class WorkerStandApplication {
    public static void main(String[] args) {
        SpringApplication.run(WorkerStandApplication.class, args);
    }
}
