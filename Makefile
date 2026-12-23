GOLANGCI_LINT ?= $(shell go env GOPATH)/bin/golangci-lint
GOLANGCI_LINT_VERSION := v2.15.0

.PHONY: lint fmt test lint-install run debug hook-install

lint:
	@echo "Running golangci-lint..."
	@if [ ! -x "$(GOLANGCI_LINT)" ]; then \
		echo "golangci-lint is not installed. Run: make lint-install"; \
		exit 1; \
	fi
	@$(GOLANGCI_LINT) run --config .golangci.yml --timeout=5m ./...
	@echo "golangci-lint passed."

test:
	@go build ./... && go vet ./... && go test -race -count=1 -p 1 ./...

fmt:
	@if [ ! -x "$(GOLANGCI_LINT)" ]; then \
		echo "golangci-lint is not installed. Run: make lint-install"; \
		exit 1; \
	fi
	@$(GOLANGCI_LINT) fmt --config .golangci.yml ./...

lint-install:
	@go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

run:
	@go run ./cmd/worker

debug: lint
	@go run ./cmd/worker

hook-install:
	@git config core.hooksPath .githooks
	@chmod +x .githooks/pre-commit .githooks/pre-push
	@echo "Git hooks installed. Commits run lint; pushes run lint and tests."
