BINARY   := groupfinder
PKG      := ./cmd/groupfinder
DIST     := dist

.PHONY: all build test vet clean run cross

all: vet test build

build:
	go build -trimpath -o $(BINARY) $(PKG)

test:
	go test ./...

vet:
	go vet ./...

run: build
	./$(BINARY) -config config.example.yaml -start 1 -end 20 -workers 2

# Cross-compilation (pure Go, CGO_ENABLED=0)
cross:
	@mkdir -p $(DIST)
	GOOS=linux   GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(DIST)/$(BINARY)-linux-amd64   $(PKG)
	GOOS=linux   GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(DIST)/$(BINARY)-linux-arm64   $(PKG)
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(DIST)/$(BINARY)-windows-amd64.exe $(PKG)

clean:
	rm -rf $(DIST) $(BINARY)
