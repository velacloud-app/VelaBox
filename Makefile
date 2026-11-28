BINARY := velabox
BIN_DIR := bin
CMD_PKG := ./cmd/velabox
CONFIG ?= ./configs/config.example.yaml
IMAGE ?= velabox
TAG ?= latest
PLATFORMS ?= linux/amd64,linux/arm64
BASE_VERSION := $(shell sed -n 's/.*"version"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' version.json 2>/dev/null | head -n 1)
VERSION ?= $(if $(BASE_VERSION),v$(BASE_VERSION),v0.0.0)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: build test vet run clean docker-build docker-buildx-multiarch

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(CMD_PKG)

test:
	go test -v -race ./...

vet:
	go vet ./...

run:
	VELABOX_CONFIG=$(CONFIG) go run $(CMD_PKG)

clean:
	rm -rf $(BIN_DIR)

docker-build:
	docker build -t $(IMAGE):$(TAG) .

docker-buildx-multiarch:
	docker buildx build \
		--platform $(PLATFORMS) \
		-t $(IMAGE):$(TAG) \
		--push \
		.
