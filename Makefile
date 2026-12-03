.PHONY: build check test bench demo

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
