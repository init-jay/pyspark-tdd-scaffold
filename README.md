# pyspark-tdd-scaffold
example project demonstrating test driven pyspark structured streaming development with local testing capability

we are using [deltalake medallion architecture](https://databricks.com/it/glossary/medallion-architecture) in this example, but the considerations and benefits apply more generally

### Landing Mechanism

this codebase assumes files arrive in a landing layer (s3 bucket), i.e. push based ingestion.

optionally we can modify this into a pull based ingestion design by changing the bronze layer logic to pull data (e.g. from a kafka topic)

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

## Project Layout

each sub directory contains an `__init__.py`, which configures them as packages to facilitate importing and [test scope isolation](https://docs.pytest.org/en/7.1.x/how-to/fixtures.html)

`classic` contains the pre-Lakeflow `foreachBatch`/`trigger(availableNow)` processing code
`lakeflow` contains the same pipeline expressed as Lakeflow Declarative Pipelines — see [docs/layout.md](docs/layout.md)
`tests` contains the tests

```
.
├── classic
│   ├── bronze
│   │   └── *.py
│   ├── silver
│   │   └── *.py
│   └── gold
│       ├── batch_play.py
│       └── streaming_play.py
├── lakeflow
│   ├── bronze.py
│   ├── silver.py
│   └── gold.py
├── databricks.yml
├── resources
│   ├── medallion.pipeline.yml
│   └── landing.volume.yml
├── seed
│   ├── seed_landing.sh
│   ├── landing_batch_1.json
│   └── landing_batch_2.json
├── tests
│   ├── bronze
│   │   └── *_test.py    
│   ├── silver 
│   │   └── *_test.py
│   ├── gold 
│   │   ├── batch_play_test.py
│   │   └── streaming_play_test.py
└── integration    

```

`classic/gold/` has two implementations of the same aggregation — see
[docs/layout.md](docs/layout.md).

`databricks.yml` / `resources/medallion.pipeline.yml` deploy `lakeflow/` as a
pipeline, and `seed/` has sample data for the landing volume it reads from —
see [docs/deployment.md](docs/deployment.md).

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

## Reference dataset

loosely basing off of the iFlix dataset here (just referencing the data shape)

https://www.kaggle.com/datasets/aungpyaeap/movie-streaming-datasets-iflix

## Docs

- [docs/layout.md](docs/layout.md) — classic vs. Lakeflow pipeline tracks, migrating a brownfield pipeline, merge vs. managed CDC upsert strategies, batch vs. streaming gold
- [docs/testing.md](docs/testing.md) — unit/integration testing approach, testing incremental streaming behaviour, known gaps, keeping streaming tests fast
- [docs/deployment.md](docs/deployment.md) — deploying via Databricks Asset Bundle, seeding the landing volume with sample data
