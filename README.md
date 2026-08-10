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

`deltalake` contains the processing code
`tests` contains the tests

```
.
├── deltalake
│   ├── bronze
│   │   └── *.py
│   ├── silver
│   │   └── *.py
│   └── gold
│   │   └── *.py
├── tests
│   ├── bronze
│   │   └── *_test.py    
│   ├── silver 
│   │   └── *_test.py
│   ├── gold 
│       └── *_test.py          
└── integration    

```
## Considerations

### Unit Testing

*code should be modularised so that new functionality can be validated by `unit tests` in isolation*

- easy for someone unfamiliar with project/repo to start contributing indepedently
- easy to verify test cases against specification
- pytest `fixture` scopes should be set to `module`
  
### Integration Testing

*repo should be logically laid out so that pipeline can be validated end-to-end by `integration tests`*

- easy for reviewers to rule out any regression in functionality
- pytest `fixture` scopes should be set to `module`
  
  
## Package management

```
uv sync --extra dev
```

## Reference dataset

loosely basing off of the iFlix dataset here (just referencing the data shape)

https://www.kaggle.com/datasets/aungpyaeap/movie-streaming-datasets-iflix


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