# Get Started

See the [README](../README.md) for how this fits into the developer
workflow. This covers dev environment setup, package management, and running
the test suite locally.

## Dev Environment setup

This repo has no devcontainer of its own. It's developed as a sibling checkout
bind-mounted into the [`brickpit`](https://github.com/init-jay/brickpit)
devcontainer, which provides the Linux runtime (JDK for the local Spark JVM,
`uv`, etc.) and runs this repo's test suite from there.

To get set up:

1. Clone this repo as a sibling of `brickpit` on the host, e.g.
   `~/code/brickpit` and `~/code/pyspark-tdd-scaffold`.
2. Open `brickpit.code-workspace` from the `brickpit` checkout in VS Code and
   start its devcontainer — this repo appears bind-mounted alongside it.

`brickpit`'s devcontainer `postCreateCommand` runs `uv sync --extra dev` in
this repo automatically, so `uv run pytest tests/` works immediately once the
container is up.

## Package management

```
uv sync --extra dev
```

## Run Tests

Run a single test
```
uv run pytest tests/bronze/play_test.py
```

Run all the tests
```
uv run pytest tests/
```

When these tests run, they will create a bunch of files under `./spark-warehouse` directory, the files are cleaned up after tests completion but you can modify the tests so that the artifacts remain if you are curious about the workings of the delta log and relevant parquet files.
