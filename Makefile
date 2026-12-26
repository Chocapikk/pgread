.PHONY: build test clean snapshot release

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS := -trimpath -ldflags "-s -w -X github.com/Chocapikk/pgread/pgdump.Version=$(VERSION)"

build:
	CGO_ENABLED=0 go build $(LDFLAGS) -o pgread .

test:
	go test -v ./...

clean:
	rm -rf pgread dist/

snapshot:
	goreleaser build --snapshot --clean

release:
	goreleaser release --clean
