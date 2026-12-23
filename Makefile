COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env
TIER2 := $(COMPOSE) --profile tier2

SQLC_VERSION := v1.31.1
SEED ?= 42
TRANSFERS ?= 200

.PHONY: up down reset test invariants invariants-full lint fmt tidy sqlc proto check vuln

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

check: ## Run everything CI will run, minus the container jobs, before pushing
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo "gofmt: files need formatting" >&2; exit 1; }
	go vet ./...
	go build ./...
	@tools/guards.sh
	go test -race -count=1 ./...
	$(MAKE) sqlc
	@git diff --exit-code -- services/ledger/internal/adapter/postgres/sqlc services/transfer/internal/adapter/postgres/sqlc services/risk/internal/adapter/postgres/sqlc services/notification/internal/adapter/postgres/sqlc
	$(MAKE) lint

vuln: ## govulncheck and gitleaks (installs the tools when missing)
	@command -v govulncheck >/dev/null || go install golang.org/x/vuln/cmd/govulncheck@latest
	govulncheck ./...
	@command -v gitleaks >/dev/null || go install github.com/zricethezav/gitleaks/v8@latest
	gitleaks detect --source . --redact --no-banner

sqlc: ## Regenerate ledger, transfer, risk and notification sqlc code (pinned version)
	@go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
	@cd services/ledger && $$(go env GOPATH)/bin/sqlc generate
	@cd services/transfer && $$(go env GOPATH)/bin/sqlc generate
	@cd services/risk && $$(go env GOPATH)/bin/sqlc generate
	@cd services/notification && $$(go env GOPATH)/bin/sqlc generate

proto: ## Regenerate protobuf Go code with buf
	PATH="$$(go env GOPATH)/bin:$$PATH" buf generate
