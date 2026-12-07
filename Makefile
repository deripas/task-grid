MVN := ./mvnw -B
RUNNER := $(MAKE) -C runner

STAND := docker compose -f example/crawler/stand/compose.yaml
WORKER_STAND := docker compose -f example/worker-stand/compose.yaml
ECHO := $(MAKE) -C example/worker-stand/echo

.PHONY: help build test verify it image stand stand-down stand-it worker-stand worker-stand-down worker-stand-it clean

## help: list targets
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/^## /  /'

## build: compile and package all modules without tests
build:
	$(MVN) package -DskipTests
	$(RUNNER) build

## test: unit tests
test:
	$(MVN) test
	$(RUNNER) test

## verify: clean build, unit tests and architecture rules of Java and Go (run before every commit)
verify:
	$(MVN) clean verify
	$(RUNNER) check
	$(ECHO) check

## it: integration tests: Java node against the runner image (needs Docker); not part of verify
it:
	$(MVN) -Pit verify

## stand: docker-compose stand of the crawler (a cluster of three url-managers); Ctrl+C stops it
stand:
	$(MVN) package -DskipTests -pl example/crawler/url-manager -am
	$(STAND) up --build

## stand-down: remove the containers and volumes of the stand (also of services it no longer has)
stand-down:
	$(STAND) down -v --remove-orphans

## stand-it: StandIT - the stand under requests, a url-manager stopped in the middle (needs Docker)
stand-it:
	$(MVN) -Pstand verify -pl example/crawler/url-manager -am -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false

## worker-stand: docker-compose stand of the remote worker (three nodes under a load generator, echo handlers)
worker-stand:
	$(MVN) package -DskipTests -pl example/worker-stand/node -am
	$(WORKER_STAND) up --build

## worker-stand-down: remove the containers of the worker stand
worker-stand-down:
	$(WORKER_STAND) down -v --remove-orphans

## worker-stand-it: WorkerStandIT - failures under load (a pod cut off, a runner killed, a node stopped), attempts of a partition never overlap (needs Docker)
worker-stand-it:
	$(MVN) -Pstand verify -pl example/worker-stand/node -am -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false

## image: docker image of runner
image:
	$(RUNNER) image

## clean: remove build output
clean:
	$(MVN) clean
	rm -rf runner/bin
