COUNT ?= 20

.PHONY: .uv install rebuil-lockfile erase-coverage fast-test stress-test only-test report-coverage xml-coverage test
.SILENT: .uv install rebuil-lockfile erase-coverage fast-test stress-test only-test report-coverage xml-coverage test

.uv:
	uv -V || echo 'Please install uv: https://docs.astral.sh/uv/getting-started/installation/'

install: .uv
	uv sync --frozen --all-extras --all-groups --python 3.11
	uv run --group prek prek install --prepare-hooks

rebuild-lockfiles: .uv
	uv lock --upgrade

erase-coverage: .uv
	uv run coverage erase

fast-test: .uv erase-coverage
	uv run coverage run -m pytest tests/unit
	uv run coverage report --omit 'repid/connections/**' --show-missing

stress-test: .uv
	uv run pytest tests/unit -q -x --count=$(COUNT)

only-test: .uv
	uv run coverage run -m pytest tests/

report-coverage: .uv
	uv run coverage report --no-skip-covered --show-missing

xml-coverage: .uv
	uv run coverage xml --fail-under=0

test: .uv erase-coverage only-test xml-coverage report-coverage
