.PHONY: build check test bench demo soak capture-bench private-check

build:
	cargo build --release --manifest-path rust/Cargo.toml

check:
	cargo fmt --manifest-path rust/Cargo.toml -- --check
	cargo clippy --manifest-path rust/Cargo.toml --all-targets -- -D warnings

test:
	cargo test --locked --manifest-path rust/Cargo.toml

bench:
	cargo run --release --manifest-path rust/Cargo.toml --example book_bench -- 1000000

demo:
	cargo run --release --manifest-path rust/Cargo.toml -- --config rust/config/replay-demo.toml replay rust/fixtures/demo.jsonl

# Local-only validation; no CI is configured.
OUTPUT ?= /tmp/bruit-validation
COLLECT_SECONDS ?= 120
PAPER_SECONDS ?= 60
DEPTH ?= 10
UPDATES ?= 100000

soak:
	cargo run --locked --release --manifest-path rust/Cargo.toml --example validate_workload -- soak --output "$(OUTPUT)" --collect-seconds $(COLLECT_SECONDS) --paper-seconds $(PAPER_SECONDS)

capture-bench:
	@test -n "$(CAPTURE)" || (echo 'Set CAPTURE to a recorded JSONL file'; exit 1)
	cargo run --locked --release --manifest-path rust/Cargo.toml --example validate_workload -- bench --capture "$(CAPTURE)" --depth $(DEPTH) --updates $(UPDATES)

private-check:
	cargo run --locked --release --manifest-path rust/Cargo.toml -- private-check
