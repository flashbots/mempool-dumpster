.DEFAULT_GOAL := build

VERSION := $(shell git describe --tags --always --dirty="-dev")

##@ Help

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "Usage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

.PHONY: v
v: ## Show the current version
	@echo "Version: ${VERSION}"

##@ Building

.PHONY: build
build: clean-build  ## build the binaries
	@mkdir -p build
	go build -trimpath -ldflags "-X github.com/flashbots/mempool-dumpster/common.Version=${VERSION}" -v -o ./build/mempool-dumpster cmd/main.go

.PHONY: website
website: ## Build the website and upload to R2
	go run cmd/main.go website build --upload

.PHONY: docker
docker: ## Build the docker image
	docker build --platform linux/amd64 --build-arg VERSION=${VERSION} . -t mempool-dumpster

.PHONY: generate-blockrazor
generate-blockrazor: ## Regenerate BlockRazor gRPC client code (needs protoc, protoc-gen-go, protoc-gen-go-grpc)
	protoc --proto_path=collector/blockrazorpb \
		--go_out=collector/blockrazorpb --go_opt=paths=source_relative \
		--go-grpc_out=collector/blockrazorpb --go-grpc_opt=paths=source_relative \
		relay.proto

##@ Development

clean-build: ## Clean build files
	rm -rf build/

clean-dev: ## Clean dev files
	rm -rf out/ test/

website-dev: ## Run the website in dev mode (hot reloading templates)
	go run cmd/main.go website dev

test: ## Run tests
	go test ./...

test-race: ## Run tests with -race flag
	go test -race ./...

lint: ## Run all the linters
	gofmt -d -s .
	gofumpt -d -extra .
	go vet ./...
	staticcheck ./...
	golangci-lint run

fmt: ## Run formatters (updates code in place)
	gofmt -s -w .
	gofumpt -extra -w .
	gci write .
	go mod tidy

lt: fmt lint test ## Run fmt, lint and test

gofumpt:
	gofumpt -l -w -extra .

cover:
	go test -coverprofile=/tmp/go-sim-lb.cover.tmp ./...
	go tool cover -func /tmp/go-sim-lb.cover.tmp
	unlink /tmp/go-sim-lb.cover.tmp

cover-html:
	go test -coverprofile=/tmp/go-sim-lb.cover.tmp ./...
	go tool cover -html=/tmp/go-sim-lb.cover.tmp
	unlink /tmp/go-sim-lb.cover.tmp
