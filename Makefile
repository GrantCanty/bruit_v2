.PHONY: build check test bench demo poc soak capture-bench private-check py-build py-test py-demo

build:
	cargo build --locked --release --workspace --bins --manifest-path rust/Cargo.toml

check:
	cargo fmt --all --manifest-path rust/Cargo.toml -- --check
	cargo clippy --manifest-path rust/Cargo.toml --workspace --all-targets -- -D warnings

test:
	cargo test --locked --workspace --manifest-path rust/Cargo.toml

bench:
	cargo run --release --manifest-path rust/Cargo.toml -p bruit-core --example book_bench -- 1000000

demo:
	cargo run --release --manifest-path rust/Cargo.toml -- --config rust/config/replay-demo.toml replay rust/fixtures/demo.jsonl

poc:
	cargo run --locked --release --manifest-path rust/Cargo.toml -p bruit-core --example execution_realism_poc

PY_EXT_DIR ?= rust/crates/bruit-py/python
py-build:
	@mkdir -p "$(PY_EXT_DIR)"
	@if [ "$$(uname -s)" = "Darwin" ]; then \
		RUSTFLAGS="-C link-arg=-undefined -C link-arg=dynamic_lookup" cargo build --locked --release --manifest-path rust/Cargo.toml -p bruit-py --features extension-module; \
		cp rust/target/release/libbruit_py.dylib "$(PY_EXT_DIR)/bruit_py.so"; \
	else \
		cargo build --locked --release --manifest-path rust/Cargo.toml -p bruit-py --features extension-module; \
		cp rust/target/release/libbruit_py.so "$(PY_EXT_DIR)/bruit_py.so"; \
	fi

py-test: py-build
	PYTHONPATH="$(PY_EXT_DIR)" python3 -m unittest discover -s rust/crates/bruit-py/tests -p 'test_*.py' -v

py-demo: py-build
	PYTHONPATH="$(PY_EXT_DIR)" python3 rust/crates/bruit-py/examples/python_strategy_demo.py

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

# Saved public book-feed validation. OUTPUT must name a new directory.
FEED_BIN_DIR ?= $(if $(CARGO_TARGET_DIR),$(CARGO_TARGET_DIR),rust/target)/release
FEED_SECONDS ?= 60
REPLAY_SPIN_US ?= 1000
REPLAY_FLAGS ?=
SAVED_CAPTURE_ARG = $(if $(CAPTURE),--capture "$(CAPTURE)",)

.PHONY: saved-feed-compare kraken-replay-verify feed-server
saved-feed-compare: build
	cargo build --locked --release --manifest-path rust/Cargo.toml --example validate_workload
	python3 rust/tools/compare_saved_feed.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(FEED_SECONDS) --depth $(DEPTH) --spin-us $(REPLAY_SPIN_US) $(SAVED_CAPTURE_ARG) $(REPLAY_FLAGS)

# First capture must pass before two further independent live validations.
kraken-replay-verify: build
	cargo build --locked --release --manifest-path rust/Cargo.toml --example validate_workload
	python3 rust/tools/verify_kraken_replay.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(FEED_SECONDS) --depth $(DEPTH) --spin-us $(REPLAY_SPIN_US) $(REPLAY_FLAGS)

feed-server:
	@test -n "$(CAPTURE)" || (echo 'Set CAPTURE to a recorded JSONL file'; exit 1)
	cargo run --locked --release --manifest-path rust/Cargo.toml -p bruit-replay-server --bin bruit-feed -- serve --capture "$(CAPTURE)" --mode saved --spin-us $(REPLAY_SPIN_US) $(REPLAY_FLAGS)

RECEIVER_ROUNDS ?= 2
.PHONY: receiver-compare
receiver-compare: build
	@test -n "$(CAPTURE)" || (echo 'Set CAPTURE to a monotonic JSONL capture'; exit 1)
	python3 rust/tools/compare_receivers.py --capture "$(CAPTURE)" --output "$(OUTPUT)" --bin-dir "$(FEED_BIN_DIR)" --rounds $(RECEIVER_ROUNDS) --spin-us $(REPLAY_SPIN_US) $(REPLAY_FLAGS)

# Public connection measurements, three sequential captures by default.
CONNECTION_FLAGS ?=
.PHONY: connection-latency
connection-latency: build
	python3 rust/tools/measure_connection_latency.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(FEED_SECONDS) $(CONNECTION_FLAGS)
	python3 rust/tools/analyze_connection_latency.py "$(OUTPUT)"

# Reproduce the original two-symbol depth-100 recording queue workload.
.PHONY: depth100-recording
depth100-recording: build
	@test -n "$(CAPTURE)" || (echo 'Set CAPTURE to a complete depth-100 JSONL capture'; exit 1)
	cargo build --locked --release --manifest-path rust/Cargo.toml -p bruit-client --example validate_workload
	python3 rust/tools/validate_depth100_recording.py --bin-dir "$(FEED_BIN_DIR)" --capture "$(CAPTURE)" --output "$(OUTPUT)" --seconds $(COLLECT_SECONDS)

SOAK_SECONDS ?= 180
SOAK_FLAGS ?= --record
CAPACITY_FLAGS ?=
.PHONY: runtime-soak streaming-capacity
runtime-soak: build
	python3 rust/tools/validate_runtime_soak.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(SOAK_SECONDS) $(SOAK_FLAGS)

streaming-capacity: build
	@test -n "$(CAPTURE)" || (echo 'Set CAPTURE to a complete public-book JSONL capture'; exit 1)
	python3 rust/tools/validate_streaming_capacity.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --captures "$(CAPTURE)" $(CAPACITY_FLAGS)

.PHONY: paper-persistence
paper-persistence: build
	python3 rust/tools/validate_paper_persistence.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(FEED_SECONDS)

# Read-only report for an existing soak directory; never stops or extends it.
SOAK_STATUS_FLAGS ?=
.PHONY: soak-status
soak-status:
	python3 rust/tools/soak_status.py --input "$(OUTPUT)" $(SOAK_STATUS_FLAGS)

.PHONY: paired-native-stalls
paired-native-stalls: build
	python3 rust/tools/capture_paired_stalls.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(FEED_SECONDS)

.PHONY: l3-soak
L3_FLAGS ?=
L3_DEPTH ?= 100
l3-soak: build
	python3 rust/tools/capture_l3.py --bin-dir "$(FEED_BIN_DIR)" --output "$(OUTPUT)" --seconds $(SOAK_SECONDS) --depth $(L3_DEPTH) $(L3_FLAGS)
