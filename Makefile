.PHONY: test test-race test-e2e build lint fmt fmt-check db-setup db-apply-script

test:
	go test ./...

test-race:
	go test -race ./...

test-e2e:
	go test -tags=e2e ./test/e2e -v

build:
	CGO_ENABLED=0 go build -trimpath -o bin/health-check-service ./cmd/health-check-service

lint: fmt-check
	go vet ./...
	go vet -tags=e2e ./test/e2e

fmt:
	gofmt -l -w .

fmt-check:
	@unformatted="$$(gofmt -l .)"; \
	if [ -n "$$unformatted" ]; then \
		echo 'gofmt required for:' >&2; \
		echo "$$unformatted" >&2; \
		exit 1; \
	fi

db-setup:
	psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -f migrations/001_initial_schema.sql

db-apply-script:
	test -n "$(SQL_FILE)"
	psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -f "$(SQL_FILE)"
