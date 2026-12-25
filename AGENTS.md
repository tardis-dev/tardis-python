# tardis-python

Public PyPI package (`tardis-dev`). Python client for historical cryptocurrency market data replay and CSV dataset downloads.

## Build & Test

Use [`uv`](https://docs.astral.sh/uv/) for dependency management, test runs, formatting, and package builds.

```bash
uv sync --locked --group dev             # install locked dev dependencies
uv run pytest                            # fast offline test suite (excludes @pytest.mark.live by default)
uv run pytest -m live                    # opt-in live tests against tardis.dev endpoints
uv run black --check tardis_dev tests    # check formatting
uv build --no-sources                    # build wheel and sdist
```

`pyproject.toml` sets `addopts = "-m 'not live'"` so plain `uv run pytest` stays fast and offline (matching `.github/workflows/ci.yaml`). Run `uv run pytest -m live` only when a change or investigation depends on live `tardis.dev` endpoints.

## Editing Rules

- Keep backward compatibility for public exports listed in `tardis_dev/__init__.py` (`__all__`) — this is a published PyPI package.
- Run `uv run black --check tardis_dev tests` before handoff and before staging, committing, or opening a PR.

## Validation

- For source, test, dependency, or build configuration changes, run `uv run pytest` and `uv run black --check tardis_dev tests`.
- When packaging or build config changes, also run `uv build --no-sources`.

## Publishing

Published via GitHub Actions (`publish.yaml`). Do not publish manually unless explicitly requested.
