LINT := $(shell command -v golangci-lint || echo $$(go env GOPATH)/bin/golangci-lint)
HOST ?= alertengine

.PHONY: check build run kill-test tools deploy

check: ## format, vet, lint and test; must pass before a deploy
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run gofmt -w ." && exit 1)
	go vet ./...
	$(LINT) run
	go test -race ./...

build:
	go build -o bin/alertengine .

run: build ## run locally with the key from .env, without the live stream
	set -a && . ./.env && set +a && ./bin/alertengine serve

kill-test: build ## kill -9 during eval ticks; no alert may be lost or repeated
	python3 scripts/kill_test.py bin/alertengine

tools: ## the linter must be built with the project's Go version
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest

deploy: check ## build for the server and switch over; HOST is an SSH host
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/alertengine-linux .
	scp bin/alertengine-linux deploy/install.sh deploy/alertengine.service deploy/Caddyfile $(HOST):/tmp/
	ssh $(HOST) 'sudo sh /tmp/install.sh'
