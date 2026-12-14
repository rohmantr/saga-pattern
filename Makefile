COMPOSE := docker compose -f deploy/docker-compose.yml --env-file .env

.PHONY: up down test lint fmt tidy

.env:
	cp .env.example .env

up: .env ## Start local infra (Postgres, NATS, Redis, MinIO, Mailpit)
	$(COMPOSE) up -d

down: .env ## Stop local infra and remove volumes
	$(COMPOSE) down -v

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