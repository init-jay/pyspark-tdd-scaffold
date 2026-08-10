# pyspark-tdd-scaffold
Example project demonstrating test driven pyspark structured streaming development with fast local unit testing and remote integration testing.

## Developer Workflow

Tests first run entirely against a local, embedded Spark session with fixtured data — nothing touches
a real workspace until you deliberately deploy. This enables changes to `fail fast` early in the development cycle for both humans and AI agents modifying the project. Fully fixtured local tests also allow you to test possible future scenarios that have not yet been encountered in actual dev workspace historical data.


Once local tests pass, the codebase is then deployed to a real Databricks Workspace (dev) via DABs, where the same codebase can run on actual DBR runtimes against higher volume dev data.

```mermaid
flowchart LR
    subgraph Local["Local — no workspace needed"]
        direction LR
        C(["write code"])
        PT(["uv run pytest tests/"])
        C --> PT
    end
    subgraph Workspace["Databricks Workspace (dev)"]
        direction LR
        BV(["bundle validate"])
        BD(["bundle deploy"])
        BR(["bundle run"])
        BV --> BD --> BR
    end
    PT -->|tests pass| BV
```

See [docs/get-started.md](docs/get-started.md) for dev environment setup and
running the tests locally, and [docs/deployment.md](docs/deployment.md) for
the full contributor loop, including what each dry-run step has caught in
practice.

## Data Flow

We are using [deltalake medallion architecture](https://databricks.com/it/glossary/medallion-architecture) in this repo, but the logic of incremental curation through layers is transferrable beyond medallion naming conventions.

Repo files are organised by each layer's transformations (.py files) which build the data object.

Typically, the relationship is 1-to-1, where a single transformation builds a single data object. This convention can be flexed though, where a transformation (.py) can modify multiple data objects (multiple sinks). 

If you are used to `dbt`'s convention of defining data object (models), where the relationship is strictly 1-to-1, maybe think of `dbt`'s way as "object centric" and this repo's convention as "transform centric".


```mermaid
flowchart BT
    
        L[Landing<br/> raw data]
        subgraph Bronze
            AL(["Ingestion"])
            B[structured data]
            AL --> B
        end
        L --> AL
        subgraph Silver
            DC(["Dedupe, Cleanse"])
            S[cleansed data]
            DC --> S
        end
        subgraph Gold
            WA(["Windowed Aggregation"])
            T[aggregated data]
            WA --> T
        end
        S --> WA
    B --> DC

    subgraph Legend
        direction LR
        LD[data object]
        LT(["transformation"])
    end

    style Bronze fill:#8C5A2B,color:#000
    style Silver fill:#C0C0C0,color:#000
    style Gold fill:#FFD700,color:#000
```

### Landing Mechanism

This repo assumes files arrive in a landing layer (s3 bucket or UC Volume), i.e. push based ingestion.

Optionally we can modify this into a pull based ingestion design by changing the bronze layer logic to pull data (e.g. from a kafka topic), but it is not explored within this repo.

## Pipeline Style

Bronze and silver each run as either a hand-rolled `foreachBatch` job
(`classic/`) or a managed Lakeflow Declarative Pipeline (`lakeflow/`) —
two distinct deployment paths:

- **Classic** (`classic/`) — would deploy to production as a Databricks Job
  made of **notebook tasks**, but that deployment isn't demonstrated in this
  repo (only tested locally via `pytest`). This is the classical pattern seen around ~2022.
- **Lakeflow** (`lakeflow/`) — deploys as a Lakeflow pipeline resource via
  Databricks Asset Bundle, which *is* demonstrated end-to-end. This is the modern pattern more typical of greenfield projects ~2025.

In this repo, `lakeflow/` deliberately imports from `classic/` to play with the interoperability and explore a possible upgrade path for brownfield projects.

See
[docs/layout.md](docs/layout.md) for the full breakdown of these choices.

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

## Reference dataset

loosely basing off of the iFlix dataset here (just referencing the data shape)

https://www.kaggle.com/datasets/aungpyaeap/movie-streaming-datasets-iflix

## Docs

- [docs/get-started.md](docs/get-started.md) — dev environment setup, package management, running the test suite locally
- [docs/layout.md](docs/layout.md) — classic vs. Lakeflow pipeline tracks, migrating a brownfield pipeline, merge vs. managed CDC upsert strategies, batch vs. streaming gold
- [docs/testing.md](docs/testing.md) — unit/integration testing approach, testing incremental streaming behaviour, known gaps, keeping streaming tests fast
- [docs/deployment.md](docs/deployment.md) — deploying via Databricks Asset Bundle, seeding the landing volume with sample data
