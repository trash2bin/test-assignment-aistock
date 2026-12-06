BINARY := stocksync
PKG := ./cmd/stocksync

.PHONY: run build test race vet check clean

run:
	go run $(PKG)

build:
	go build -trimpath -o $(BINARY) $(PKG)

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: vet race

clean:
	rm -rf $(BINARY) dist
