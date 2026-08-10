# `from pyspark import pipelines as dp` (Lakeflow Declarative Pipelines,
# formerly DLT) is provided by the Databricks Runtime pipeline execution
# context, not by the `pyspark==4.0.0` this project pins for the classic
# `deltalake/` track — so nothing under `lakeflow/` is importable, or
# exercised by `uv run pytest`, outside of an actual pipeline run/update.
# It's validated by deploying it (Phase 4) and running
# `databricks bundle validate` / a pipeline update, not by local tests. See
# README "Two ways to run this pipeline".
