# Modernization Plan — pyspark-tdd-scaffold (2026)

Baseline audited: `pyspark==4.0.0`, `delta-spark==4.0.0`, Python 3.12.3, DBR 17 LTS
alignment (last touched 2025-11-21). The TDD philosophy (modular pure functions,
module-scoped fixtures, unit vs. integration split) is still the right idea for
2026 — this plan modernizes the *implementation* around it and closes gaps the
current code has against current Databricks conventions, rather than replacing
the approach.

Each phase is independently mergeable. Priority order reflects impact vs. effort.

---

## Phase 0 — Hygiene (small, do first)

- [x] Remove this repo's own `.devcontainer/` (Dockerfile + devcontainer.json).
      The intent is a single multi-repo workspace: this repo is bind-mounted
      as a sibling into the `brickpit` devcontainer
      (`.devcontainer/devcontainer.json` there, opened via
      `brickpit.code-workspace`), so a second, standalone devcontainer here is
      redundant and just another thing to keep in sync. Update this README's
      "Dev Environment setup" / "Mac BootStrap" section to instead point at
      opening `brickpit.code-workspace` in the sibling `brickpit` checkout.
      Requires the `brickpit` devcontainer to actually be able to run this
      repo's test suite first (Java for the local Spark JVM, `uv sync` for
      this repo's own deps) — done as part of this change, tracked in
      `brickpit`'s own devcontainer config, not here.
- [x] Add CI: `.github/workflows/test.yml` running `uv sync --extra dev` +
      `uv run pytest tests/` on push/PR. There is currently no CI at all —
      the whole point of a TDD scaffold falls flat if tests only run locally.
- [x] Loosen `requires-python = "==3.12.3"` to `">=3.12,<3.13"` — pinning to a
      single patch version forces contributors onto that exact interpreter
      build for no real benefit.
- [x] Bump `moto>=3.1.16` to a current major (moto 5.x) — 3.x is multiple
      majors behind and the mock API surface has moved on.
- [x] Broaden `.gitignore` beyond `*.pyc` to cover `.venv/`, `*.egg-info/`,
      `spark-warehouse/`, `artifacts/`, `.pytest_cache/`.

## Phase 1 — Modernize the existing Structured Streaming example

- [x] Replace `trigger(once=True)` with `trigger(availableNow=True)` in both
      `classic/bronze/play.py` (`AutoLoad.WriteData`) and
      `classic/silver/play.py` (`Transformations.PropagateData`). `Once`
      has been superseded by `availableNow` (multi-batch, checkpoint-resumable)
      since Spark 3.3 — this scaffold is the reference example, it should not
      teach the deprecated trigger.
- [x] Move from two-level Hive-style naming (`CREATE DATABASE`, `database.table`,
      manual `LOCATION`) to three-level Unity Catalog naming
      (`catalog.schema.table`) in `BronzeContext`/`SilverContext` and the
      `MetastoreOps`/setup fixtures. UC is the default governance model for
      any workspace created in the last few years; a scaffold that only
      demonstrates the legacy Hive metastore pattern is teaching a shape
      production code won't have. Locally this just means renaming the
      dataclass fields and `CREATE SCHEMA` instead of `CREATE DATABASE` —
      full enforcement isn't testable outside a real workspace (see Phase 5).
- [x] Adopt `chispa.assert_df_equality` in `tests/` and `integration/` —
      `chispa` is already a declared dev dependency but every current test
      does manual `.count()` / `.toPandas()` checks instead. Structural
      DataFrame equality (column order, types, values) is what chispa is for
      and catches more than a row count.
- [x] Implement `classic/gold/play.py` — it's currently an empty stub, so
      the medallion story the README promises (bronze → silver → gold) isn't
      actually demonstrated end-to-end. A small aggregation (e.g. daily
      minutes-viewed per user) with matching unit + integration tests closes
      the loop.

## Phase 2 — Actually test streaming, not just batch-shaped transforms

Audited 2026-08-10: every current unit/integration test calls
`trigger(availableNow=True)` exactly once per test and asserts on the resulting
table — that's indistinguishable from testing a batch write. Nothing currently
proves the pipeline behaves correctly across multiple micro-batches, which is the
actual point of Structured Streaming. This is a correctness gap in what the
scaffold already claims to teach, not new surface area, so it's sequenced
immediately after Phase 1 rather than alongside the additive tracks below.

- [x] Add an explicit "second batch" test to `tests/bronze/play_test.py` and
      `tests/silver/play_test.py`: write additional source data after the first
      `trigger(availableNow=True)` run, rerun it, and assert only the new rows were
      picked up via the existing checkpoint. This is the single highest-value gap —
      right now nothing proves the checkpoint actually makes reads incremental.
- [x] Document (README + inline comments) why the `bronze_context`/`silver_context`
      checkpoint paths are reused across module-scoped tests — it's what makes
      `test_dupes_do_not_propagate` meaningful, but nothing currently explains it, so
      it reads as an accident of fixture scoping rather than a deliberate mechanism.
- [x] Add a stateful/watermarked example (windowed aggregation and/or
      `dropDuplicatesWithinWatermark`) as a new layer or an alternate gold pipeline.
      Watermarked stateful processing is the hardest and most-asked-about part of
      Structured Streaming, and the scaffold currently has zero coverage of it.
      Added `classic/gold/streaming_play.py`: a watermarked, tumbling-window
      `foreachBatch`-merge aggregation alongside the existing batch `RefreshGold`,
      with `tests/gold/streaming_play_test.py` covering cross-batch accumulation
      within a window and events being dropped once the watermark passes them.
- [x] Resolve the untested `AutoLoad.ReadSource` gap: either swap in a locally
      testable substitute for the `cloudFiles` source in a dedicated read-path test,
      or explicitly document in the README that the Autoloader read path is untested
      by design pending the Phase 5 real-compute integration tests.
      Documented in README ("Known gap: the AutoLoader read path is untested") —
      a local substitute isn't feasible since `cloudFiles` only runs on Databricks
      Runtime; closing it for real needs the Phase 5 real-compute tests.

## Phase 3 — Add a Lakeflow Declarative Pipelines track

New pipeline development on Databricks in 2026 defaults to Lakeflow
Declarative Pipelines (formerly DLT), not hand-rolled `foreachBatch`. The
scaffold's core idea — extract pure, unit-testable transform functions and
keep framework glue as thin wrappers — survives that move intact, so this is
additive, not a rewrite.

- [x] Add a parallel `lakeflow/` directory that wraps the *same*
      `Transformations.prefix_user_id`-style pure functions already covered
      by unit tests in thin `@dp.table` / `@dp.expect_or_drop` decorators.
- [x] Show the silver upsert (`delta_upsert`) done the Lakeflow-native way via
      `create_auto_cdc_flow` (APPLY CHANGES) instead of a hand-rolled
      `DeltaTable.merge`, and note in the README when you'd still want manual
      merge control vs. the managed CDC flow.
- [x] Document in README: "two ways to run this pipeline" — classic
      `foreachBatch`/`trigger(availableNow)` (full control, what's here today)
      vs. Lakeflow (managed orchestration + built-in data-quality
      expectations) — and that unit tests are written identically either way.

## Phase 4 — Deployment story via DABs

The scaffold currently stops at "tests pass locally" — it never shows how the
pipeline actually ships to a workspace, which is the other half of TDD in
practice.

- [x] Add `databricks.yml` + `resources/*.yml` defining the bronze/silver/gold
      flow as a Lakeflow Job (or Pipeline resource) with `dev`/`prod` targets,
      parameterizing catalog/schema/warehouse per target.
      Added `resources/medallion.pipeline.yml`: one pipeline resource
      covering `lakeflow/` (bronze/silver/gold are three schemas under one
      catalog, so no single default schema fits); catalog, landing volume
      path, and `silver.upsert_strategy` are all pipeline `configuration`
      params, overridden per `dev`/`prod` target in `databricks.yml`. Landing
      storage is `resources/landing.volume.yml`, a managed UC Volume,
      seeded manually — see README "Seeding the landing volume with sample
      data" (`seed/seed_landing.sh`, idempotent).

      Deployed and dry-run (`databricks bundle run -t dev medallion
      --validate-only`) against a real workspace, which caught two bugs
      `bundle validate` and local `pytest` couldn't: `root_path: ../lakeflow`
      left `classic/` off `sys.path` (lakeflow/silver.py and gold.py import
      from it) — fixed to `root_path: ..`; and `silver_upsert_strategy:
      merge`'s `@dp.foreach_batch_sink` doesn't run at all against this real
      (Free Edition) workspace (`[SINKS_NOT_SUPPORTED_IN_SEG]`) — `auto_cdc`
      validates cleanly there instead. That error name points at serverless
      egress control, which Databricks' docs gate to the Enterprise tier —
      surprising on Free Edition, so likely Free Edition's serverless
      compute has its own egress restriction reusing SEG's error path, not
      licensed SEG itself; unconfirmed, but the failure itself is
      reproduced. Consequently flipped `silver_upsert_strategy`'s default
      from `merge` to `auto_cdc` (`merge` is now opt-in) — see README "When
      to still reach for a hand-rolled merge vs. the managed CDC flow".

      Then ran it for real (`databricks bundle run -t dev medallion`, no
      `--validate-only`) end to end against the real workspace, twice:
      landed `seed/landing_batch_1.json`, ran the pipeline, and confirmed via
      SQL warehouse query that `workspace.gold.user_minutes_viewed` matched
      expectations exactly (`iflix_764504178919`: 28.0,
      `iflix_489626272003`: 7.0). Landed `seed/landing_batch_2.json` and
      reran — `workspace.silver.player` went from 2 rows to 3 (only the new
      event, not a reprocess), and `iflix_764504178919`'s total updated to
      33.0 (28 + 5), the same incremental-checkpoint behavior
      `test_dupes_do_not_propagate` proves locally, now confirmed against
      real Auto Loader + a real UC Volume + a real deployed Lakeflow
      pipeline, not just a local `SparkSession`.
- [x] Add a CI step (or documented manual command) for
      `databricks bundle validate --strict -t dev`.
      Documented as a manual command (README "Deploying via Databricks Asset
      Bundle") rather than wired into CI — this repo's CI has no workspace
      credentials configured, same reasoning as gating Phase 5 behind a
      manual/credentialed trigger instead of every PR.
- [x] README section: local test → bundle validate → bundle deploy →
      bundle run, as the full contributor loop.
- [x] Renamed `deltalake/` → `classic/` repo-wide (package, every import,
      `pyproject.toml`'s package-discovery `include`, all cross-references in
      `lakeflow/*.py`, README, this file). "deltalake" never actually
      distinguished the two tracks — `lakeflow/` also writes Delta tables —
      whereas "classic" matches what README/comments already called it
      everywhere. Added README "What this implies for upgrading a brownfield
      pipeline to Lakeflow": `lakeflow/*.py` importing `Transformations`/
      `MetastoreOps` unmodified from `classic/` isn't just a convenience
      here, it's the realistic shape of a real migration — the
      transformation layer carries over nearly as-is, and the work
      concentrates in the orchestration/glue layer around it, which is
      exactly the boundary `classic/`'s own `Transformations`/`*Context`
      split was already drawing pre-Lakeflow.

## Phase 5 — Real-compute integration tests (optional, higher cost)

- [ ] Add an alternate integration-test mode using Databricks Connect against
      real serverless compute + a throwaway UC schema (created/torn down per
      run), complementing the existing local-session + moto-mocked-S3
      integration tests. This is the only way to actually catch UC
      permission/catalog-namespace issues, which the local Hive-metastore
      emulation can't surface.
- [ ] Gate this behind a separate CI job (manual trigger or nightly) since it
      needs live credentials and costs money — don't run it on every PR.

## Phase 6 — Make the repo self-documenting for AI-assisted contributions

- [ ] Add a project `CLAUDE.md` capturing: layer structure (`classic/<layer>`
      + mirrored `tests/<layer>`), the "add a new layer" checklist, the
      module-scoped-fixture rule, and pointers to the relevant skills already
      available in this workspace (`databricks-pipelines`,
      `databricks-spark-structured-streaming`, `databricks-dabs`,
      `databricks-unity-catalog`) so an AI agent extending this repo lands on
      the same conventions a human contributor would.
- [ ] Once Phase 3/4 land, cross-link them from `CLAUDE.md` so an agent asked
      to "add a new bronze source" or "deploy this" doesn't have to
      rediscover the pattern from scratch.

---

## Suggested sequencing

1. Phase 0 (hygiene) + Phase 1 (fix deprecated trigger, finish gold, use
   chispa) — these are corrections to what's already here, no new surface
   area, highest value per effort.
2. Phase 2 (actually test streaming) — closes a correctness gap in what the
   scaffold already claims to teach before any new tracks are layered on top.
3. Phase 6 (CLAUDE.md) — cheap, and makes every subsequent phase easier to
   execute correctly via AI assistance.
4. Phase 3 (Lakeflow track) — the biggest conceptual gap vs. 2026 convention.
5. Phase 4 (DABs deployment) — closes the "how do I actually ship this" gap.
6. Phase 5 (real-compute integration tests) — optional, do last, costs money.
