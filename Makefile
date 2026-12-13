.PHONY: check fmt-check lint test

check: fmt-check lint test

fmt-check:
	cargo fmt --all --check

# Same commands as the CI jobs (.github/workflows/ci.yml): a green `make check` means a green fmt/clippy/unit run.
lint:
	cargo clippy --workspace --all-targets -- -D warnings

test:
	cargo test -p json2sql -p json2sql-worker --lib --bins
