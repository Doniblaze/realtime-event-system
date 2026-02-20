.PHONY: build test run clean producer

build:
	go build -o bin/server ./cmd/server
	go build -o bin/producer ./cmd/producer

test:
	go test -v -race -count=1 ./...

run:
	go run ./cmd/server

producer:
	go run ./cmd/producer

docker-up:
	docker compose up -d server

docker-down:
	docker compose down

clean:
	rm -rf bin/

fmt:
	gofmt -w .
