# Contributing

Thanks for helping improve TaskProbe. Keep changes focused, preserve the
documented lifecycle semantics, and avoid claims about behavior the tests do
not observe.

## Development setup

TaskProbe requires Python 3.11 or newer. The CI matrix currently tests Python
3.11 through 3.14 on Linux and Windows.

```shell
python -m venv .venv
python -m pip install -e ".[dev,test,integration-taskiq]"
```

Run the relevant checks before opening a pull request:

```shell
python -m pytest -q
python -m ruff check src tests
python -m ruff format --check src tests
python -m mypy src/taskprobe
python -m build --sdist --wheel
python -m twine check dist/*
```

Concurrency tests should use explicit events or TaskProbe checkpoints for
coordination, not arbitrary sleeps. Add bounded timeouts to prevent hangs and
verify cancellation cleanup when a change affects task lifetime.

## Changes and pull requests

- Add or update focused tests for changed behavior.
- Update user documentation and the changelog for user-visible changes.
- Keep optional framework dependencies out of the core dependency set.
- Document adapter capabilities and unsupported broker semantics.
- Do not add a framework compatibility claim without contract tests for it.
- Do not publish packages or create releases as part of a pull request.

Pull requests should explain the problem, the behavioral change, test results,
and any compatibility or documentation impact.
