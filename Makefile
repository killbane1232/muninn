CARGO ?= cargo
CARGO_TARGET_DIR ?= $(CURDIR)/target
export CARGO_TARGET_DIR
HUGINN = third_party/huginn-messenger/Cargo.toml

.PHONY: all build test test-rns package check-release
all: build

build:
	$(CARGO) build --locked --release
	mkdir -p dist
	cp "$(CARGO_TARGET_DIR)/release/muninn-rns" dist/muninn-rns

test:
	$(CARGO) fmt --check
	$(CARGO) clippy --locked --all-targets --no-deps -- -D warnings
	$(CARGO) test --locked
	@if [ -n "$$MUNINN_TEST_POSTGRES_DSN" ]; then $(CARGO) test --locked --bin muninn-rns postgres -- --ignored; fi

test-rns: export MUNINN_TEST_BINARY = $(CURDIR)/dist/muninn-rns
test-rns: build
	$(CARGO) test --locked --test rns -- --ignored --test-threads=1
	$(CARGO) test --locked --manifest-path $(HUGINN) -p huginn-network --test loopback -- --ignored --test-threads=1
	$(CARGO) test --locked --manifest-path $(HUGINN) -p huginn-cli --test two_clients -- --ignored --test-threads=1

check-release:
	sh scripts/check-rns-release.sh

package: build
	sh scripts/package-rns.sh
