# Progress log

Newest entry at the top. Every PR adds one.

## 17/12/2026 · P1-A Bronze

- Added `src/finpipe/bronze.py`: reads a raw CSV with every column as a string,
  adds `_source_file` and `_loaded_at`, and appends it to the table for its
  department layout. A file that is already loaded is skipped.
- Added `notebooks/01_bronze.py`, `scripts/profile_raw.py`, two fixtures and
  15 tests.
- Filled in SOURCES.md and started DECISIONS.md.
- Checked on the four real files with local Spark: 8579 rows loaded, every cell
  matches Python's own CSV parser, and a second load added no rows.
- Not run in Databricks yet. To do that: pull the branch in the Git folder,
  upload the four CSVs to `/Volumes/workspace/bronze/landing` and run
  `notebooks/01_bronze.py` twice. The second run should skip all four files.
  If the volume does not exist yet, the first run creates it and stops, asking
  for files.
- Next: Brief P1-B, silver.

## 17/12/2026 · Starter kit

- Added CLAUDE.md, CI (ruff + pytest on Linux with Java for PySpark),
  SOURCES.md, this log.
- Next: Brief P1-A, bronze ingestion and the first tests.

## Plan

- [x] P1-A · Bronze: read each raw CSV as-is, add _source_file and _loaded_at
- [ ] P1-B · Silver: conform department layouts to one schema, quality rules,
      quarantine table
- [ ] P1-C · Gold: reporting tables + SQL dashboard
- [ ] P1-D · Unity Catalog grants as SQL, lineage screenshots
- [ ] P1-E · Deploy and schedule the job
- [ ] P1-F · README for reviewers

## Lessons

(newest first)

### 17/12/2026 · P1-A Bronze

- A `.csv` file is not always a plain table. The Police file has 9 records of
  title and legend above its header, and the Energy file is Windows-1252, not
  UTF-8. Profiling the files before writing the reader showed both.
- Spark 4 rejects Windows-1252 with an error. A small test that wrote an en dash
  in that encoding found this before the real file did.
- Line counts are not row counts. The Housing file has 6109 line breaks but 4949
  contracts, because some descriptions run over several lines.
- Spark's default CSV mode drops extra fields without saying so. `FAILFAST` turns
  that into an error.
