COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env
TIER2 := $(COMPOSE) --profile tier2

.PHONY: up down reset test lint fmt tidy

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

lint:
	@GL=$$(command -v golangci-lint || echo "$$(go env GOPATH)/bin/golangci-lint"); \
	if [ -x "$$GL" ]; then "$$GL" run ./...; \
	else echo "golangci-lint not installed, running go vet only"; go vet ./...; fi

fmt:
	gofmt -w -l .

tidy:
	go mod tidy
