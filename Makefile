LINT := $(shell command -v golangci-lint || echo $$(go env GOPATH)/bin/golangci-lint)
HOST ?= alertengine

.PHONY: check build run kill-test tools server-config deploy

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

server-config: ## once per server: send the key from .env and the public host name
	@test -n "$(DOMAIN)" || (echo "set DOMAIN, for example DOMAIN=203-0-113-7.sslip.io" && exit 1)
	@grep '^API_KEY=' .env | ssh $(HOST) 'sudo sh -c "umask 077; cat >/etc/alertengine.env"'
	@echo "$(DOMAIN)" | ssh $(HOST) 'sudo tee /etc/alertengine.hostname'

deploy: check ## build for the server's processor and switch over; HOST is an SSH host
	arch=$$(ssh $(HOST) uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/') && \
		CGO_ENABLED=0 GOOS=linux GOARCH=$$arch go build -trimpath -ldflags="-s -w" -o bin/alertengine-linux .
	scp bin/alertengine-linux deploy/install.sh deploy/alertengine.service deploy/Caddyfile $(HOST):/tmp/
	ssh $(HOST) 'sudo sh /tmp/install.sh'
