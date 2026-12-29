.PHONY: all fmt vet test bench build verify mock tidy clean

GO ?= go

all: verify

fmt:
	gofmt -s -w .

vet:
	$(GO) vet ./...

test:
	$(GO) test -race -count=1 ./...

bench:
	$(GO) test -run='^$$' -bench=. -benchmem ./internal/...

build:
	$(GO) build -o bin/ ./cmd/...

verify:
	./scripts/verify.sh

mock:
	$(GO) run ./cmd/mock-upstream --addr :9001

tidy:
	$(GO) mod tidy

clean:
	rm -rf bin
