BINARY := bin/llm-cost-router
VERSION ?= v0.1.0

.PHONY: build test vet demo clean

build:
	@mkdir -p bin
	go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o $(BINARY) ./cmd/llm-cost-router

test:
	go test -race -cover ./...

vet:
	go vet ./...

demo: build
	./$(BINARY) --demo

clean:
	rm -rf bin
