[private]
default:
    @just --list

setup:
    @uv sync --locked --all-groups
    @lefthook install

test:
    @uv run --locked pytest -q

coverage:
    @uv run --locked pytest --cov --cov-report=term-missing -q

format:
    @uv run --locked ruff format

check-static:
    @uv run --locked ruff check
    @uv run --locked ruff format --check
    @uv run --locked mypy

check: check-static coverage

build:
    @rm -rf dist build
    @uv build --sdist
    @uv build --wheel dist/stagedoor-*.tar.gz

# Build the sdist and wheel, then install each with its dependencies into a fresh environment and smoke-test it.
check-dist: build
    #!/usr/bin/env bash
    set -euo pipefail
    version=$(uv version --short)
    work=$(mktemp -d)
    trap 'rm -rf "$work"' EXIT
    tar -tzf "dist/stagedoor-${version}.tar.gz" | grep -qx "stagedoor-${version}/uv.lock" || {
        echo "check-dist: the sdist carries no uv.lock" >&2
        exit 1
    }
    for archive in "dist/stagedoor-${version}-py3-none-any.whl" "dist/stagedoor-${version}.tar.gz"; do
        if [ ! -f "$archive" ]; then
            echo "check-dist: $archive was not built" >&2
            exit 1
        fi
        env_dir="$work/$(basename "$archive")-env"
        uv venv --quiet --python 3.13 "$env_dir"
        uv pip install --quiet --python "$env_dir/bin/python" "$archive"
        reported=$(cd "$work" && "$env_dir/bin/stagedoor" --version)
        if [ "$reported" != "stagedoor $version" ]; then
            echo "check-dist: $archive reports '$reported', expected 'stagedoor $version'" >&2
            exit 1
        fi
        (cd "$work" && "$env_dir/bin/stagedoor" send --help > /dev/null)
    done

# Cut a release with curtains: --dry-run, patch|minor|major or X.Y.Z, --yes.
[positional-arguments]
release *args:
    @curtains "$@"

# ruleset check, not to be merged
