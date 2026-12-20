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

## Silver (P1-B)

### Why a mapping per layout

Each department layout has its own dict in `src/finpipe/schema.py`, saying which
bronze column feeds each silver column, or `None` when the department doesn't
publish it. A new layout needs one more dict and one fixture. The parsing code
stays as it is.

Parsing is shared. Dates, money and ABNs go through the same functions whatever
the layout, because the profile showed the formats overlap: every department
writes day/month/year and dollar amounts with commas. A per-layout date format
would break the first time a department changed how it wrote one row.

A test checks every mapping against `LAYOUTS` in `bronze.py`, so a renamed
bronze column fails CI instead of turning into a column of nulls.

### Why quarantine instead of dropping

Nobody can see a dropped row. If a total looks low, you can't tell whether there
were fewer contracts or the pipeline threw some away. Every bronze row ends up
in exactly one of `silver.contracts` or `silver.contracts_quarantine`, and the
notebook stops if the counts don't add up.

A quarantined row keeps the rule that sent it there, a reason in plain English,
every other issue found, and the bronze row as published (`_bronze_row`, as
JSON). Someone can read the reason, fix the source or the rule, and rerun
silver. Silver is rebuilt from bronze each time, so nothing has to be patched by
hand.

### Why a blank ABN is a warning, and only where a source publishes ABNs

A source file publishes ABNs when its layout has an ABN column and at least one
row in the file has a value in it. Silver decides this for each file every time
it runs (`abn_published_by_source` in `silver.py`).

Which sources publish ABNs, from the profile of the files in `data/raw`:

| Source | ABN column | Filled | What silver does |
|---|---|---|---|
| Housing (`contracts_housing`) | none | n/a | ABN not published by this department. No per-row warning; `supplier_abn` is null. |
| Environment (`contracts_environment`) | `Supplier ABN` | 0 of 940 rows | ABN not published by this department. No per-row warning. |
| Police (`contracts_police`) | `Supplier ABN` | 0 of 2523 rows | ABN not published by this department. No per-row warning. |
| Energy (`contracts_energy`) | `Supplier ABN` | 136 of 167 rows | Published. Each blank row gets a `missing_abn` warning. |

A source that never fills in ABNs tells us something about the source, so it
is recorded here once. A warning on every one of its rows would repeat that
thousands of times and bury the blanks that matter. In a file where some rows
have an ABN, a blank one means a single supplier's ABN is missing, and that
row gets the warning.

If Environment or Police publish a file with some ABNs filled in, silver starts
warning on that file's blank rows without a code change. Their older files stay
as not published. Update this table when that happens.

A blank ABN is a warning, not an error. The contract still happened; we just
can't match the supplier on ABN.

An ABN that is there but fails the ATO's 11-digit checksum is wrong, and
anything joined on it would be wrong too. That is an error.

A value under $10,000 is a warning too. The contract is real; it may not have
needed disclosing.

### Why negative values stay in silver

Environment and Energy publish negative values. They are variations that
reduced a contract, or credits, and they are part of what was spent. Dropping
them, or sending them to quarantine, would make every total too high. They stay
in silver with `is_variation_or_credit = true`, and gold reports net totals,
which add them in.

A value of exactly $0 is a warning, not an error. See the next section.

### Why a $0 value is a warning

At first a $0 value was an error, on the guess that it was a placeholder or a
typo. Running silver on the real files showed 84 rows at $0, all from
Environment. In 83 of them the description says "Establishment of a Standing
Offer Arrangement (SOA)" or ends in "SOA". A standing offer arrangement sets up
a panel of suppliers, and the spending happens later through separate orders,
so $0 is the value the department publishes for it.

These rows now stay in silver with a `value_not_stated` warning and with
`is_value_not_stated = true`. Gold will leave them out of averages and value
bands, where a $0 would drag the numbers down.

The one $0 row that doesn't mention a standing offer (Environment, "Scientific
Modelling Activity Data Incident", 27/09/2024) gets the same warning. The PR
lists it so someone can check it against the source.

### What counts as a duplicate, and what is a variation

A row is a duplicate only when every business field matches another row in the
same department: agency, contract ID, supplier name, ABN, description, award
date, value, procurement method, limited tender reason and category
(`BUSINESS_FIELDS` in `schema.py`). Text is compared after trimming, and case
counts. The earliest loaded copy stays in silver and the others go to
quarantine as `duplicate_contract`. This is the same contract published twice,
for example when one file is loaded under two names.

A contract ID with more than one value or award date is a variation: the
department published the contract again after it changed. All those rows stay
in silver, and every row of that contract ID gets `is_variation = true`, since
the file doesn't say which one is the original. Rows without a contract ID are
never flagged, because there is nothing to link them by. The same ID with the
same value and date but other wording (a corrected description, say) is kept
too, without the flag.

Duplicates are only looked for among rows with no errors. Otherwise a broken
copy loaded first could push a good copy into quarantine and leave nothing in
silver.

### Why some formats are refused rather than guessed

A two-digit year (`1/2/24`), a month-first date, an Excel serial number, money
with more than two decimals or commas in odd places all go to quarantine. Each
could be read more than one way, and a wrong guess would look exactly like good
data. `scripts/check_silver_on_raw.py` lists every value that fails to parse, so
if the real files use one of these formats it can be added on purpose with a
test.

### Why the future-date check uses Brisbane time

Serverless sessions run in UTC. Between midnight and 10am in Brisbane, UTC is
still on the day before, so a contract awarded today would look like it's in the
future. `brisbane_today()` takes the date in Queensland whatever the session's
time zone.

### Why the serverless environment is pinned in a file

`environment.yml` sets serverless environment version 4, which is Spark 4.0, the
same line as the `pyspark` pin in `pyproject.toml`. Without it the notebooks run
on the workspace default, and a Databricks upgrade could change how dates parse
with no change in the repo. A test keeps the two pins together.
