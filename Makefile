GO_TOOL      := go -C tools tool
COMPOSE      := docker compose -f deploy/docker-compose.yml
SERVICES     := config-api outbox-relay delivery-node migrate
GO_MODULES   := . api tools
GENERATED    := api/gen internal/storage/postgres/db
POSTGRES_DSN ?= postgres://config_platform:config_platform@localhost:5432/config_platform?sslmode=disable

.PHONY: all generate proto sqlc tidy lint test test-unit build images up down logs smoke check-generated migrate-up migrate-down migrate-status

all: generate lint test build

generate: proto sqlc

proto:
	buf generate

sqlc:
	$(GO_TOOL) sqlc generate -f ../sqlc.yaml

tidy:
	@for m in $(GO_MODULES); do (cd $$m && go mod tidy) || exit 1; done

lint:
	buf lint
	buf format --diff --exit-code
	golangci-lint run ./...

test-unit:
	go test -race -short -count=1 ./...

test:
	go test -race -count=1 ./...
	go -C api vet ./...

build:
	@mkdir -p bin
	@for s in $(SERVICES); do go build -trimpath -o bin/$$s ./cmd/$$s || exit 1; done

images:
	@for s in $(SERVICES); do docker build --build-arg SERVICE=$$s -t config-platform/$$s:dev . || exit 1; done

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

smoke:
	./scripts/smoke.sh

check-generated: generate tidy
	@git diff --exit-code -- $(GENERATED) '*go.mod' '*go.sum'
	@test -z "$$(git status --porcelain -- $(GENERATED))" || (git status --porcelain -- $(GENERATED); echo "generated code is out of date: run make generate"; exit 1)

migrate-up:
	POSTGRES_DSN='$(POSTGRES_DSN)' go run ./cmd/migrate up

migrate-down:
	POSTGRES_DSN='$(POSTGRES_DSN)' go run ./cmd/migrate down

migrate-status:
	POSTGRES_DSN='$(POSTGRES_DSN)' go run ./cmd/migrate status
