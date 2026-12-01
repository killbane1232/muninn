GO ?= go
.PHONY: all test build library package check-release
all: build
build:
	mkdir -p dist
	$(GO) build -trimpath -o dist/muninn-rns .
test:
	$(GO) test ./...
check-release:
	sh scripts/check-rns-release.sh
package:
	sh scripts/package-rns.sh
