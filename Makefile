GO_VARS := CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GO111MODULE=on

.PHONY: resolve test lint build run

resolve:
	@echo "Resolving dependencies..."
	$(GO_VARS) go mod tidy
	$(GO_VARS) go mod vendor

# DB-backed tests run only when TEST_DATABASE_URL is set (see README).
test:
	@echo "Running tests..."
	@go test -v ./...

lint:
	@echo "Vetting..."
	@go vet ./...

build:
	@echo "Building..."
	$(GO_VARS) go build -mod=vendor -a -o bin/broker ./cmd/main.go

run:
	@echo "Running..."
	@./bin/broker
