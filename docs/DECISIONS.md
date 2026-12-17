# Design decisions

Newest section at the bottom. Each one says what was chosen and why.

## Bronze (P1-A)

### How the department layouts differ

From `uv run python scripts/profile_raw.py` on the four files in `data/raw`:

| | Housing | Environment | Police | Energy |
|---|---|---|---|---|
| Rows | 4949 | 940 | 2523 | 167 |
| Columns | 17 | 25 | 29 (4 have no heading) | 23 |
| Encoding | UTF-8 | UTF-8 | UTF-8 | Windows-1252 |
| Records above the header | 0 | 0 | 9 (title and legend) | 0 |
| Agency column | `Agency name` | `Agency (Dept or Stat Body)` | `Agency (Dept or Stat Body)` | `Agency name` |
| Contract ID | none | `Contract reference number`, always empty | `Contract reference number`, always empty | `Contract ID`, always filled |
| Award date sample | `9/02/2018` | `31/7/2024` | `10/07/2023` | `8/09/2020` |
| Value sample | `$3,640,884` | `$432,571` and ` $1,666,152.52 ` | ` $18,480.00 ` | ` $61,339.74 ` and `-$49,410.28 ` |
| Commence and finish dates | no such columns | always empty | always empty | mostly filled |
| Supplier ABN | no such column | always empty | always empty | 136 of 167, with commas (`68,143,449,067`) |

Silver has to deal with these:

- The limited tendering reason has three different headings.
- Every award date is day/month/year, but Environment leaves out the leading
  zero in the month.
- Values have dollar signs, thousands commas and sometimes spaces around them.
  Environment and Energy also have negative values.
- 357 Police rows have non-breaking spaces after `QPS`, which a plain trim
  does not remove.

### Why every bronze column is a string

Type inference guesses. Spark would read `$432,571` as text anyway, but it could
turn an ID into a number and lose a leading zero. Bronze keeps the published
text, so silver can be fixed and run again without going back to the CSV.
Parsing happens in silver, where a value that fails can go to quarantine with a
reason.

The one thing that changes is the column names. Delta tables do not accept
spaces or brackets in names by default, so `Agency (Dept or Stat Body)` becomes
`agency_dept_or_stat_body`. `scripts/profile_raw.py` prints both names. Empty
cells are stored as null.

### Why one table per layout

With a single table, bronze would have to map the layouts to each other before
loading, and it would no longer be raw. Separate tables keep each department's
own columns. The mapping is silver's job.

A file is matched on its full list of columns. If a department changes its
template, the load stops with `UnknownLayoutError` until someone adds the new
layout to `LAYOUTS` in `src/finpipe/bronze.py`.

### Why loads are idempotent

Jobs get retried and notebooks get run twice. Bronze is append only, so we could
not delete the duplicates afterwards. Before appending, `load_file` checks
whether the table already has rows with the same `_source_file`, and skips the
file if it does.

The check uses the file's path, not its contents. A corrected file uploaded
under the same name is skipped, so give it a new name. The same file uploaded
under two names is loaded twice. The check also assumes one load at a time.

### Why the CSV reader is set up this way

- `multiLine` is on because some contract descriptions contain line breaks.
- `FAILFAST` stops the load if a row has too many or too few fields. Spark's
  default mode would cut off the extra fields without an error.
- The header is found by looking for the award date column. Open source Spark
  cannot skip the 9 records above the Police header, and the Databricks
  `skipRows` option would not run in local tests. Those 9 records are the
  template's title and legend, so they are not loaded.
- Spark 4 refuses Windows-1252, which the Energy file uses. It is read as
  ISO-8859-1 and the characters that differ are swapped back.

### Why PySpark 4.0

Databricks serverless environment 4 uses Python 3.12 and Databricks Connect 17,
which is the Spark 4.0 line. Newer environments exist, but code that runs on 4.0
should also run on them.
