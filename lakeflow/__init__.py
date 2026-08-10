# `from pyspark import pipelines as dp` (Lakeflow Declarative Pipelines,
# formerly DLT) is provided by the Databricks Runtime pipeline execution
# context, not by the `pyspark==4.0.0` this project pins for the classic
# `deltalake/` track — so nothing under `lakeflow/` is importable, or
# exercised by `uv run pytest`, outside of an actual pipeline run/update.
# It's validated by `databricks bundle validate` (syntax/schema only) and by
# deploying + running an actual pipeline update via the bundle in
# databricks.yml / resources/medallion_pipeline.pipeline.yml, not by local
# tests. See README "Deploying via Databricks Asset Bundle".
