COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env
TIER2 := $(COMPOSE) --profile tier2

SQLC_VERSION := v1.31.1
SEED ?= 42
TRANSFERS ?= 200

.PHONY: up down reset test invariants invariants-full lint fmt tidy sqlc proto

.env:
	cp .env.example .env

up: .env ## Start local Tier 1 infra (Postgres, NATS, Redis)
	$(COMPOSE) up -d

down: .env ## Stop containers, keep volumes
	$(TIER2) down

reset: .env ## Stop containers and delete volumes
	$(TIER2) down -v

test:
	go test -race ./...

invariants: ## Run CI-sized invariant property test (TRANSFERS=200 SEED=42 by default)
	INVARIANTS_SEED=$(SEED) INVARIANTS_TRANSFERS=$(TRANSFERS) go test -v -tags=invariants -timeout 300s ./test/invariants/...

invariants-full: ## Run full 10k invariant test (local AC gate, not CI)
	INVARIANTS_SEED=$(SEED) INVARIANTS_TRANSFERS=10000 go test -v -tags=invariants -timeout 1800s ./test/invariants/...

lint:
	@GL=$$(command -v golangci-lint || echo "$$(go env GOPATH)/bin/golangci-lint"); \
	if [ -x "$$GL" ]; then "$$GL" run ./...; \
	else echo "golangci-lint not installed, running go vet only"; go vet ./...; fi

fmt:
	gofmt -w -l .

tidy:
	go mod tidy

sqlc: ## Regenerate ledger, transfer, risk and notification sqlc code (pinned version)
	@go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
	@cd services/ledger && $$(go env GOPATH)/bin/sqlc generate
	@cd services/transfer && $$(go env GOPATH)/bin/sqlc generate
	@cd services/risk && $$(go env GOPATH)/bin/sqlc generate
	@cd services/notification && $$(go env GOPATH)/bin/sqlc generate

proto: ## Regenerate protobuf Go code with buf
	PATH="$$(go env GOPATH)/bin:$$PATH" buf generate
