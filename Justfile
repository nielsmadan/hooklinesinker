[private]
default:
    @just --list

setup:
    @cargo fetch --locked
    @npm ci
    @lefthook install
    @just doctor

doctor:
    @bash scripts/doctor.sh

install:
    @cargo install --path . --locked --force

uninstall:
    @cargo uninstall hooklinesinker

test:
    @cargo test

lint:
    @cargo clippy --all-targets --all-features -- -D warnings
    @npm run lint

check-adapters:
    @npm run check-all

format:
    @cargo fmt

# Formatting, lint, adapter type checks, Rust tests, and release-tool tests.
check:
    @just check-adapters
    @python3 -B -m unittest discover -s scripts -p 'test_*.py'
    @cargo fmt --check
    @cargo clippy --locked --all-targets --all-features -- -D warnings
    @cargo test --locked

# Release artifacts + SHA256SUMS in dist/. Pass targets to build a subset.
[positional-arguments]
build-release *TARGETS:
    @bash scripts/build-release.sh "$@"

# Assemble dist/ from <binaries>/binary-<target>/hooklinesinker and check its version against Cargo.toml.
check-dist binaries="binaries":
    #!/usr/bin/env bash
    set -euo pipefail
    bash scripts/build-release.sh --binaries "{{binaries}}"
    expected="$(python3 -c 'import tomllib; print(tomllib.load(open("Cargo.toml", "rb"))["package"]["version"])')"
    actual="$(./dist/hooklinesinker-macos-universal version --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["version"])')"
    if [ "$actual" != "$expected" ]; then
        echo "assembled binary version $actual does not match Cargo.toml version $expected" >&2
        exit 1
    fi
    echo "dist verified at version $expected"

[positional-arguments]
release *args:
    @LEFTHOOK=0 curtains "$@"

# Build and drop a fresh binary straight onto the active install, bypassing version
# promotion (which reuses an equal version and would ignore a rebuilt one). For local
# iteration only — a real change ships as a version bump + release.
refresh-active:
    #!/usr/bin/env bash
    set -euo pipefail
    data="${XDG_DATA_HOME:-$HOME/.local/share}/hooklinesinker"
    link="$data/bin/hooklinesinker"
    cargo build --release
    active="$(target/release/hooklinesinker doctor --json || true)"
    if printf '%s' "$active" | python3 -c 'import json,sys; checks={c["name"]: c for c in json.load(sys.stdin)["checks"]}; sys.exit(0 if "declared with" in checks["active_executable"]["detail"] else 1)'; then
        echo "an executable is declared; hooks do not use the private copy" >&2
        echo "replace the declared binary instead, or run install --consumer <name> --no-executable" >&2
        exit 1
    fi
    if [ ! -L "$link" ]; then
        echo "no active hooklinesinker install at $link" >&2
        echo "activate one first: hooklinesinker install --consumer <name>" >&2
        exit 1
    fi
    target="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$link")"
    tmp="$(mktemp "$(dirname "$target")/hooklinesinker.XXXXXX")"
    cp target/release/hooklinesinker "$tmp"
    chmod +x "$tmp"
    mv -f "$tmp" "$target"
    echo "refreshed $target"
    "$link" version --json

clean:
    @cargo clean
    @rm -rf dist
