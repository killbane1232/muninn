GO ?= go
.PHONY: all test test-rns build package check-release
all: build
build:
	mkdir -p dist
	$(GO) build -trimpath -o dist/muninn-rns .
test:
	$(GO) test ./...
test-rns:
	RNS_INTEGRATION=1 $(GO) test -race -count=1 -timeout 3m ./internal/rnsnet
check-release:
	sh scripts/check-rns-release.sh
package:
	sh scripts/package-rns.sh
