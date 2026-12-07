.PHONY: check build

## check: vet and tests (make verify of the root runs it)
check:
	go vet ./...
	go test ./...

## build: the binary into bin/
build:
	go build -o bin/echo .
