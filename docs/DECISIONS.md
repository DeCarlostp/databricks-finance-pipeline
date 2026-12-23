# Design decisions

Newest section at the bottom. Every entry has five parts: Decision, Why,
Alternatives considered, What would change at scale, and In an interview,
which is how I'd explain it out loud.

## Index

Bronze (P1-A)

- [How the department layouts differ](#how-the-department-layouts-differ): profile the four raw files first, and let the profile decide what silver handles.
- [Why every bronze column is a string](#why-every-bronze-column-is-a-string): bronze keeps the published text; parsing happens in silver, where a failure has a reason.
- [Why one table per layout](#why-one-table-per-layout): each department's columns stay as published; mapping is silver's job.
- [Why loads are idempotent](#why-loads-are-idempotent): a file already in bronze, by path, is skipped, so a rerun can't append it twice.
- [Why the CSV reader is set up this way](#why-the-csv-reader-is-set-up-this-way): `multiLine`, `FAILFAST`, a header found by its award date column, and Windows-1252 handled by hand.
- [Why PySpark 4.0](#why-pyspark-40): the same Spark line as serverless environment 4.

Silver (P1-B)

- [Why a mapping per layout](#why-a-mapping-per-layout): one dict per layout, shared parsing for dates, money and ABNs.
- [Why quarantine instead of dropping](#why-quarantine-instead-of-dropping): every bronze row lands in silver or quarantine, with the rule and a reason.
- [Why a blank ABN is a warning, and only where a source publishes ABNs](#why-a-blank-abn-is-a-warning-and-only-where-a-source-publishes-abns): warn on a blank ABN only in files that fill some in; a bad checksum is an error.
- [Why negative values stay in silver](#why-negative-values-stay-in-silver): credits and reducing variations are real spending, so they stay and are flagged.
- [Why a $0 value is a warning](#why-a-0-value-is-a-warning): $0 is how Environment publishes a standing offer arrangement.
- [What counts as a duplicate, and what is a variation](#what-counts-as-a-duplicate-and-what-is-a-variation): every business field must match to be a duplicate; the same ID with a new value or date is a variation.
- [Why some formats are refused rather than guessed](#why-some-formats-are-refused-rather-than-guessed): ambiguous dates and amounts go to quarantine.
- [Why the future-date check uses Brisbane time](#why-the-future-date-check-uses-brisbane-time): serverless runs in UTC, which is a day behind Brisbane before 10am.
- [Why the serverless environment is pinned in a file](#why-the-serverless-environment-is-pinned-in-a-file): `environment.yml` set version 4. Replaced in P1-C.

Gold (P1-C)

- [Why the environment is pinned in each notebook's header](#why-the-environment-is-pinned-in-each-notebooks-header): the header always takes effect, and a test ties it to the `pyspark` pin.
- [Financial year](#financial-year): 1 July to 30 June, by award date.
- [Size bands](#size-bands): seven fixed bands, including Credit and Value not stated.
- [$0 values and credits in gold](#0-values-and-credits-in-gold): $0 rows are left out of averages; shares use gross value.
- [Procurement method labels](#procurement-method-labels): merge spellings that mean the same; keep the uncertain ones as published.
- [How much of the data has a procurement method](#how-much-of-the-data-has-a-procurement-method): about one in twenty, so every share shows its coverage.
- [No supplier names in gold](#no-supplier-names-in-gold): some suppliers are sole traders, so gold only has counts and shares.
- [Why gold is checked against silver](#why-gold-is-checked-against-silver): the notebook stops if gold's contracts or net value differ from silver's.
- [Why there is no budget against actual table](#why-there-is-no-budget-against-actual-table): no source publishes budgets.

Governance (P1-D)

- [Why comments and tags come from code](#why-comments-and-tags-come-from-code): reviewed in a PR and tested against the real columns.
- [Why the notebook compares before it writes](#why-the-notebook-compares-before-it-writes): only statements that change something run, so a rerun runs nothing.
- [Why the grants are a SQL file nobody runs yet](#why-the-grants-are-a-sql-file-nobody-runs-yet): Free Edition doesn't have the groups; a test checks the design.
- [The column mask on supplier_abn](#the-column-mask-on-supplier_abn): engineers see ABNs, everyone else sees `[masked]` or null.
- [Why the dashboard compares departments, not years](#why-the-dashboard-compares-departments-not-years): each file covers a different period, so a line over years would show publishing dates.

Job (P1-E)

- [Why weekly, on Sunday at 16:00](#why-weekly-on-sunday-at-1600): sources change a few times a year; a failure email at 16:00 arrives when I can act on it.
- [Why serverless](#why-serverless): the only compute on Free Edition, and it suits short weekly runs.
- [Why one retry per task](#why-one-retry-per-task): one retry for platform hiccups, auto-optimization off so it's the only one; the 2 hour job timeout stops a hang.
- [Why a 10-minute run-duration warning](#why-a-10-minute-run-duration-warning): a run five times longer than normal gets flagged, long before the 2 hour timeout.
- [Why the job runs from GitHub](#why-the-job-runs-from-github): every run uses `main`, which only changes through a PR that passed CI.
- [Why the job was made in the UI, not deployed from the bundle](#why-the-job-was-made-in-the-ui-not-deployed-from-the-bundle): the CLI install was flagged as untrusted; the bundle records the job as code.
- [Why the bundle has no host and no email](#why-the-bundle-has-no-host-and-no-email): anyone can deploy it, and the repo holds nothing personal.
- [Why images are stripped chunk by chunk](#why-images-are-stripped-chunk-by-chunk): drop metadata chunks without re-encoding, so pixels can't change.
- [Photon fallback in silver's window checks](#photon-fallback-in-silvers-window-checks): Databricks flagged silver's window expressions; at 8,579 rows it's left as is.
- [What invalid_abn found in the Energy file](#what-invalid_abn-found-in-the-energy-file): the 5 bad ABNs come from a spreadsheet that stored ABNs as numbers, so they stay in quarantine.
- [Known gap: raw ABNs in quarantine](#known-gap-raw-abns-in-quarantine): the mask covers `silver.contracts` only; grants keep analysts away from quarantine.

## Bronze (P1-A)

### How the department layouts differ

**Decision.** Profile every raw file with a script before writing any
parsing code, and let the profile decide what silver has to handle.

**Why.** From `uv run python scripts/profile_raw.py` on the four files in
`data/raw`:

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

**Alternatives considered.** Writing the mappings from the column headings
alone, or looking through the files in Excel. Neither would have shown the
encoding, and a non-breaking space looks like any other space on screen.

**What would change at scale.** With many departments sending files every
week, the profile would become a check that runs on each new file, not a
script I run once. Bronze already stops on an unknown layout; a changed
encoding or header position would stop the load the same way.

**In an interview.** Before I wrote any transformation, I profiled the four
files and wrote down how they differ. That's how I found the Windows-1252
file and the non-breaking spaces in 357 Police rows, which I wouldn't have
guessed. Every cleaning step in silver goes back to a line in that profile.

### Why every bronze column is a string

**Decision.** Bronze reads every column as text, as published. Only the
column names change.

**Why.** Type inference guesses. Spark would read `$432,571` as text anyway,
but it could turn an ID into a number and lose a leading zero. Bronze keeps
the published text, so silver can be fixed and run again without going back
to the CSV. Parsing happens in silver, where a value that fails can go to
quarantine with a reason.

The one thing that changes is the column names. Delta tables do not accept
spaces or brackets in names by default, so `Agency (Dept or Stat Body)` becomes
`agency_dept_or_stat_body`. `scripts/profile_raw.py` prints both names. Empty
cells are stored as null.

**Alternatives considered.** Spark's `inferSchema`, or a typed schema given
at read time. With a typed schema, a value that doesn't fit either stops the
load or becomes null, and the text that was there is gone.

**What would change at scale.** Text columns take more space than typed
ones, but bronze is the raw copy and is small next to what it protects. At
scale I'd keep it as text and change how silver reads it: only the files
loaded since the last run, not all of bronze every time.

**In an interview.** Bronze is my copy of exactly what the department
published, so every column is a string. If a parsing rule turns out to be
wrong, I fix silver and rerun it from bronze without downloading anything
again. Parsing in silver also means a bad value lands in quarantine with a
reason instead of failing the load.

### Why one table per layout

**Decision.** Each department layout gets its own bronze table, with that
department's own columns.

**Why.** With a single table, bronze would have to map the layouts to each
other before loading, and it would no longer be raw. Separate tables keep each
department's own columns. The mapping is silver's job.

A file is matched on its full list of columns. If a department changes its
template, the load stops with `UnknownLayoutError` until someone adds the new
layout to `LAYOUTS` in `src/finpipe/bronze.py`.

**Alternatives considered.** One wide table with every column from every
layout, mostly null, or one table that stores each row as JSON with the
layout's name next to it.

**What would change at scale.** With dozens of layouts, a table each gets
hard to manage. I'd move to one bronze table that keeps each row as JSON or
`VARIANT` plus the layout name. It's still raw, and the mapping stays in
silver.

**In an interview.** I gave each layout its own bronze table, because
putting them in one table means mapping them first, and then bronze isn't
raw any more. A file whose columns don't match a known layout stops the
load, so a template change can't slip through as a column of nulls.

### Why loads are idempotent

**Decision.** Before appending, `load_file` checks whether the table already
has rows with the same `_source_file`, and skips the file if it does.

**Why.** Jobs get retried and notebooks get run twice. Bronze is append only,
so we could not delete the duplicates afterwards.

The check uses the file's path, not its contents. A corrected file uploaded
under the same name is skipped, so give it a new name. The same file uploaded
under two names is loaded twice. The check also assumes one load at a time.

**Alternatives considered.** A hash of the file's contents, or a `MERGE` on
a row key. Databricks' `COPY INTO` and Auto Loader keep their own record of
the files they've loaded.

**What would change at scale.** With many files arriving and more than one
load running, I'd use Auto Loader or `COPY INTO`, which track loaded files
themselves and handle concurrent runs. I'd add a content hash so the same
file under a new name is caught.

**In an interview.** Bronze is append only, so a double load can't be
cleaned up afterwards; it has to be prevented. The loader skips any file
whose path is already in the table, which makes a retry safe. It's a simple
check with known gaps, like a renamed copy, and I wrote those gaps down.

### Why the CSV reader is set up this way

**Decision.** The reader uses `multiLine` and `FAILFAST`, finds the header by
its award date column, and reads Energy as ISO-8859-1 with the differing
characters swapped back.

**Why.**

- `multiLine` is on because some contract descriptions contain line breaks.
- `FAILFAST` stops the load if a row has too many or too few fields. Spark's
  default mode would cut off the extra fields without an error.
- The header is found by looking for the award date column. Open source Spark
  cannot skip the 9 records above the Police header, and the Databricks
  `skipRows` option would not run in local tests. Those 9 records are the
  template's title and legend, so they are not loaded.
- Spark 4 refuses Windows-1252, which the Energy file uses. It is read as
  ISO-8859-1 and the characters that differ are swapped back.

**Alternatives considered.** Spark's default `PERMISSIVE` mode, the
Databricks-only `skipRows` option, or converting each file to UTF-8 before
upload. Converting by hand would mean bronze no longer holds the file as
published.

**What would change at scale.** With `multiLine`, Spark can't split one file
across tasks, so each file is read by one task. That's fine for files this
size. With `FAILFAST`, one bad row stops the whole load; with many large
files I'd look at Databricks' `badRecordsPath` to keep the load going and
keep the bad rows aside.

**In an interview.** Each option answers something the profile found:
line breaks inside descriptions, a title above the Police header, and one
file in Windows-1252. I chose `FAILFAST` because Spark's default mode cuts
off extra fields without telling you. I'd rather the load stop than lose
data quietly.

### Why PySpark 4.0

**Decision.** The local `pyspark` pin is 4.0.

**Why.** Databricks serverless environment 4 uses Python 3.12 and Databricks
Connect 17, which is the Spark 4.0 line. Newer environments exist, but code
that runs on 4.0 should also run on them.

**Alternatives considered.** The newest PySpark, which could let tests pass
on functions serverless environment 4 doesn't have, or running tests
through Databricks Connect, which needs a workspace for every test run.

**What would change at scale.** On a team, the pin and the environment
version would move together on a schedule, and CI would also run against a
real Databricks environment, not only local Spark.

**In an interview.** I matched local Spark to the version the notebooks run
on in Databricks, so a test that passes on my laptop means the same in the
workspace. A test checks that the pin and the notebook headers agree.

## Silver (P1-B)

### Why a mapping per layout

**Decision.** Each department layout has its own dict in
`src/finpipe/schema.py`, saying which bronze column feeds each silver
column, or `None` when the department doesn't publish it. Parsing is shared.

**Why.** A new layout needs one more dict and one fixture. The parsing code
stays as it is.

Dates, money and ABNs go through the same functions whatever the layout,
because the profile showed the formats overlap: every department writes
day/month/year and dollar amounts with commas. A per-layout date format would
break the first time a department changed how it wrote one row.

A test checks every mapping against `LAYOUTS` in `bronze.py`, so a renamed
bronze column fails CI instead of turning into a column of nulls.

**Alternatives considered.** Separate parsing code for each department, or a
date format per layout.

**What would change at scale.** With many layouts, the mappings could move
to a config file or a table that someone other than an engineer can edit,
checked by the same test against the bronze columns.

**In an interview.** Adding a department means adding one dict that says
which of its columns feeds each silver column. The parsing is shared,
because every department writes dates and money the same broad way, and a
test fails CI if a mapping names a bronze column that doesn't exist.

### Why quarantine instead of dropping

**Decision.** Every bronze row ends up in exactly one of `silver.contracts`
or `silver.contracts_quarantine`, and the notebook stops if the counts don't
add up.

**Why.** Nobody can see a dropped row. If a total looks low, you can't tell
whether there were fewer contracts or the pipeline threw some away.

A quarantined row keeps the rule that sent it there, a reason in plain English,
every other issue found, and the bronze row as published (`_bronze_row`, as
JSON). Someone can read the reason, fix the source or the rule, and rerun
silver. Silver is rebuilt from bronze each time, so nothing has to be patched by
hand.

**Alternatives considered.** Dropping bad rows, fixing them in place, or
failing the whole run on the first bad row. Lakeflow Declarative Pipelines
expectations can drop rows and count them, but the dropped rows themselves
aren't kept with a reason.

**What would change at scale.** Quarantine would need watching: a count per
rule on each run, and an alert when a rule's count jumps, which usually
means a source changed its format.

**In an interview.** I never drop a row. Each bronze row goes to silver or
to quarantine with the rule it broke and a plain-English reason, and the
notebook checks that bronze equals silver plus quarantine. If a total looks
wrong, the missing rows are in a table with an explanation.

### Why a blank ABN is a warning, and only where a source publishes ABNs

**Decision.** A blank ABN is a `missing_abn` warning, and only in a source
file that publishes ABNs. An ABN that fails the checksum is an error.

**Why.** A source file publishes ABNs when its layout has an ABN column and
at least one row in the file has a value in it. Silver decides this for each
file every time it runs (`abn_published_by_source` in `silver.py`).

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

**Alternatives considered.** A warning on every blank ABN, a blank ABN as an
error, or a fixed list of which layouts publish ABNs instead of deciding
per file.

**What would change at scale.** The per-file decision already copes with new
files. The table above is kept by hand; with many sources I'd generate it
from the data on each run.

**In an interview.** Three of the four departments never publish ABNs, so
warning on every blank would have buried the 31 Energy rows where an ABN
really is missing. Silver works out per file whether a source publishes
ABNs and only warns there. A wrong ABN is different: anything joined on it
would be wrong, so it's an error.

### Why negative values stay in silver

**Decision.** Negative values stay in silver with
`is_variation_or_credit = true`, and gold reports net totals, which add
them in.

**Why.** Environment and Energy publish negative values. They are variations
that reduced a contract, or credits, and they are part of what was spent.
Dropping them, or sending them to quarantine, would make every total too
high.

A value of exactly $0 is a warning, not an error. See the next section.

**Alternatives considered.** Sending negatives to quarantine, dropping them,
or taking the absolute value.

**What would change at scale.** Where a contract ID exists, I'd link each
credit to the contract it reduces, so spend could be reported per contract
as well as per department.

**In an interview.** A negative value in these files is a credit or a
variation that reduced a contract, so it's real spending. Quarantining it
would overstate every total. I keep it, flag it, and gold reports net
values with credits shown on their own.

### Why a $0 value is a warning

**Decision.** A $0 value stays in silver with a `value_not_stated` warning
and `is_value_not_stated = true`.

**Why.** At first a $0 value was an error, on the guess that it was a
placeholder or a typo. Running silver on the real files showed 84 rows at
$0, all from Environment. In 83 of them the description says "Establishment
of a Standing Offer Arrangement (SOA)" or ends in "SOA". A standing offer
arrangement sets up a panel of suppliers, and the spending happens later
through separate orders, so $0 is the value the department publishes for it.

Gold will leave these rows out of averages and value bands, where a $0 would
drag the numbers down.

The one $0 row that doesn't mention a standing offer (Environment, "Scientific
Modelling Activity Data Incident", 27/09/2024) gets the same warning. The PR
lists it so someone can check it against the source.

**Alternatives considered.** Keeping $0 as an error, which was the first
version, or treating only the rows that mention "SOA" as valid.

**What would change at scale.** I'd check a rule change like this with the
department that owns the data before relying on my reading of the
descriptions, and record what they said.

**In an interview.** I started with $0 as an error, then ran it on the real
files and found 84 rows, 83 of them standing offer arrangements, where $0 is
what the department publishes. So I changed the rule to a warning and kept
those rows out of averages. I like this one because the data changed my
mind.

### What counts as a duplicate, and what is a variation

**Decision.** A row is a duplicate only when every business field matches
another row in the same department; the earliest loaded copy stays. A
contract ID with more than one value or award date is a variation, and all
its rows stay.

**Why.** A row is a duplicate only when every business field matches another
row in the same department: agency, contract ID, supplier name, ABN,
description, award date, value, procurement method, limited tender reason and
category (`BUSINESS_FIELDS` in `schema.py`). Text is compared after trimming,
and case counts. The earliest loaded copy stays in silver and the others go
to quarantine as `duplicate_contract`. This is the same contract published
twice, for example when one file is loaded under two names.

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

**Alternatives considered.** Deduplicating on contract ID alone, which would
throw away variations, or keeping the latest copy instead of the earliest.

**What would change at scale.** Both checks are window functions over all of
silver, partitioned by many columns. At millions of rows I'd compare a hash
of the business fields and deduplicate new rows against what silver already
has, instead of the whole table each run. See "Photon fallback in silver's
window checks".

**In an interview.** I only call a row a duplicate when every business field
matches, because the same contract ID with a new value is the department
publishing a change, and that's real. Variations stay and are flagged. And I
only look for duplicates among rows that passed the other rules, so a broken
copy can't push the good one out.

### Why some formats are refused rather than guessed

**Decision.** A two-digit year (`1/2/24`), a month-first date, an Excel
serial number, money with more than two decimals or commas in odd places all
go to quarantine.

**Why.** Each could be read more than one way, and a wrong guess would look
exactly like good data. `scripts/check_silver_on_raw.py` lists every value
that fails to parse, so if the real files use one of these formats it can be
added on purpose with a test.

**Alternatives considered.** A lenient parser that tries every format, or
Spark's default date parsing.

**What would change at scale.** More formats would turn up. Each one would
be added on purpose with a test, and a jump in `value_not_parsed` or
`date_not_parsed` would raise an alert.

**In an interview.** If a date could mean two things, I'd rather quarantine
it than guess, because a wrong guess looks exactly like good data. A script
lists every value that fails to parse, so a new format gets added
deliberately, with a test.

### Why the future-date check uses Brisbane time

**Decision.** `brisbane_today()` takes the date in Queensland whatever the
session's time zone.

**Why.** Serverless sessions run in UTC. Between midnight and 10am in
Brisbane, UTC is still on the day before, so a contract awarded today would
look like it's in the future.

**Alternatives considered.** Setting `spark.sql.session.timeZone` in each
notebook, or comparing in UTC and accepting a day's lag.

**What would change at scale.** With sources from more than one state, the
time zone would come from each source instead of being fixed to Brisbane.

**In an interview.** Serverless runs in UTC, which is still on yesterday
until 10am in Brisbane. So the future-date check works out today's date in
Queensland, and a test runs it under three session time zones.

### Why the serverless environment is pinned in a file

**Decision.** (Replaced in P1-C.) `environment.yml` set serverless
environment version 4.

**Why.** `environment.yml` sets serverless environment version 4, which is
Spark 4.0, the same line as the `pyspark` pin in `pyproject.toml`. Without it
the notebooks run on the workspace default, and a Databricks upgrade could
change how dates parse with no change in the repo. A test keeps the two pins
together.

Replaced in P1-C: the pin now lives in each notebook's header. See below.

**Alternatives considered.** The workspace default environment.

**What would change at scale.** Nothing now: the header that replaced it is
described in the next entry.

**In an interview.** My first attempt pinned the environment in a YAML file.
It turned out the file only applied if someone picked it in each notebook,
so I moved the pin into the notebooks themselves.

## Gold (P1-C)

### Why the environment is pinned in each notebook's header

**Decision.** The environment is set in a header at the top of every
notebook, and nowhere else.

**Why.** `environment.yml` only took effect after someone picked it in each
notebook's Environment panel, so a notebook could run on another version and
the repo would never show it. Databricks also reads a header at the top of a
notebook file:

```
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
```

That header is now in every notebook and is the only place the environment is
set. `environment.yml` is gone. `tests/test_environment.py` reads the header of
every notebook in `notebooks/` and checks that its environment runs the same
Spark line as the `pyspark` pin in `pyproject.toml`. Moving to a new
environment means changing every header, the pin and the test's
`SPARK_FOR_ENVIRONMENT` table together.

**Alternatives considered.** `environment.yml` (the previous entry), or
leaving each notebook on the workspace default.

**What would change at scale.** The test already reads every notebook, so it
covers new ones. With many notebooks I'd generate the headers from one
setting instead of editing each.

**In an interview.** The environment version lives in each notebook's header,
which Databricks always reads, so the repo shows exactly what each notebook
runs on. A test fails if a header drifts from the Spark version I test
against locally.

### Financial year

**Decision.** A contract belongs to the Queensland financial year (1 July to
30 June) its `award_date` falls in, labelled like `2023-24`.

**Why.** A contract awarded on 30/06/2024 is in 2023-24 and one awarded on
01/07/2024 is in 2024-25. The award date is the only date every department
publishes; commence and finish dates are blank in three of the four sources.

Some years hold only one or two contracts (Energy 2014-15, Housing 2017-18).
These are older contracts that turn up in a later disclosure report. They are
kept, because they are real spending, but the supplier concentration query
leaves them out (see below).

**Alternatives considered.** The commence date, which three sources leave
blank, or the calendar year, which isn't how government spending is
reported.

**What would change at scale.** A shared date table with financial year,
quarter and month, joined by every gold table, instead of the calculation in
code.

**In an interview.** Queensland reports by financial year, so gold does too,
based on the award date, the only date all four departments publish. The
tests pin the boundary: 30 June is the old year, 1 July the new one.

### Size bands

**Decision.** Seven fixed bands:

| Band | Values |
|---|---|
| Credit | below $0 |
| Value not stated | exactly $0 |
| Under $10k | $0.01 to $9,999.99 |
| $10k-100k | $10,000 to $99,999.99 |
| $100k-1M | $100,000 to $999,999.99 |
| $1M-10M | $1,000,000 to $9,999,999.99 |
| $10M+ | $10,000,000 and over |

**Why.** Each band starts at its lower bound, so $10,000 is in $10k-100k.
Disclosure starts at $10,000, which is why Under $10k exists at all: a few
departments publish smaller contracts, and silver keeps them with a warning.
`size_band_order` (1 to 7, in the order above) lets a chart sort the bands.

**Alternatives considered.** Bands from the data's own percentiles, which
would move every time a file is added, or leaving credits and $0 rows in the
lowest band.

**What would change at scale.** The bands would live in a lookup table that
reporting owns, so changing them wouldn't need a code change.

**In an interview.** I used fixed bands so a chart means the same thing next
quarter. Credits and $0 rows get their own bands, so they don't distort the
small contracts, and every band has a sort order for charts.

### $0 values and credits in gold

**Decision.** A $0 row counts as a contract but stays out of every average.
A credit counts as a contract and adds into net value. Shares of value use
gross value.

**Why.** A $0 row is usually a standing offer arrangement (see Silver). In
gold it counts as a contract, is counted again in `value_not_stated`, sits in
the Value not stated band and is left out of every average. Averaging it in
would make a typical Environment contract look smaller than it is.

A negative row is a credit or a variation that reduced a contract. It counts as
a contract, adds into `net_value`, is shown on its own in `credits`, and has
its own Credit band. `gross_value` is the sum of positive values, so
`net_value = gross_value + credits` on every row.

Shares of value use gross value. A share of net value breaks when a year has
large credits: in the test fixture, Energy 2019-20 has $50,000 of contracts and
$49,410.28 of credits, so the Limited method's share of net value would be
5087%. Gross shares always fall between 0 and 1. `procurement_method_mix` has
both `value` (net, so the table adds up to silver) and `gross_value` (what the
share is worked out from).

**Alternatives considered.** Shares of net value, or leaving credits out of
gold altogether.

**What would change at scale.** Nothing in the rule. With more departments
publishing credits, the gross and net split matters more, not less.

**In an interview.** Net value is what was spent, so totals use it, but a
share of net value can go past 100% when a year has big credits. I found a
5087% share in the test fixture. So shares use gross value, and every row
carries both, with net equal to gross plus credits.

### Procurement method labels

**Decision.** Gold merges spellings that differ only in case, and `Select`
with `Selective`. A blank becomes `Not published`. `N/A` and
`Limited Market` stay as published.

**Why.** Departments spell the same method in different ways. Blanks are most
rows: 7738 of 8191 in silver. Two values are kept as published, because their
meaning isn't certain: `N/A` (Energy, 4 rows) and `Limited Market` (Police, 1
row). The `Limited Market` row has a limited tendering reason filled in, as
every `Limited` row does, but it stays as published and the limited tender
share doesn't count it.

**Alternatives considered.** Mapping `N/A` to `Not published`, or
`Limited Market` to `Limited`.

**What would change at scale.** A mapping table agreed with the departments,
so an uncertain label is settled once by the people who wrote it.

**In an interview.** I merged spellings only where they plainly mean the same
thing. For the two labels I wasn't sure about, I kept them as published,
because a wrong merge would change the limited tender share with nobody able
to see why.

### How much of the data has a procurement method

**Decision.** Any share of procurement methods is divided by the contracts
that publish a method, and shown next to that coverage,
`method_published_share`.

**Why.** In the raw files, 8,123 of 8,579 rows (94.7%) have no procurement
method: the departments publish those rows with the method blank. In all
four files, no column whose name mentions tender, offer or procurement fills
the gap:

| File | Rows | Method filled | Limited tender reason filled | Number of offers sought filled |
|---|---|---|---|---|
| Environment | 940 | 52 | 11 | 0 |
| Energy | 167 | 21 | 2 | 0 |
| Police | 2523 | 71 | 35 | 4 |
| Housing | 4949 | 312 | 137 | 13 |

The limited tender reason is never filled on a row where the method is blank,
in any file, so it can't stand in for the method. Number of offers sought is
filled on 17 rows, some of them free text. In Police, 4 rows marked `Open` or
`Select` have text in the reason column, which looks like a note in the wrong
column. They don't change the limited count.

So any share of procurement methods describes about one contract in twenty.
The dashboard's limited tender query divides by the contracts that publish a
method and puts that coverage, `method_published_share`, next to each share.
In `gold.procurement_method_mix`, the `Not published` row's
`share_of_contracts` is the part of the year with no method.

**Alternatives considered.** Dividing by all contracts, which counts a blank
as not limited, or filling the method in from the limited tender reason,
which the table above rules out.

**What would change at scale.** The coverage figure would get a threshold:
below it, the dashboard would show the share greyed out or not at all.

**In an interview.** About 95% of rows don't say how the contract was
procured, and I checked that no other column can fill the gap. So every
share is worked out over the contracts that do publish a method, and the
coverage sits next to it, so nobody reads a one-in-twenty sample as the
whole picture.

### No supplier names in gold

**Decision.** Gold tables have no supplier name or ABN column, and a test
checks every text value in every gold table against the fixture's supplier
names.

**Why.** Some suppliers are sole traders, so a table of spend by supplier
would be a table of spend by person.

`supplier_concentration` needs suppliers to rank them, so it matches them on
name (upper case, spaces collapsed; most sources have no ABN) and only returns
the count and the top 10's share. A department year with ten suppliers or
fewer always has a share of 1. The dashboard query leaves those years out,
which also keeps out the years with a single contract, where a department total
is in effect one supplier's total.

**Alternatives considered.** A spend-by-supplier table, or one with hashed
supplier names. A hash of a known name can be worked out again by hashing the
name, so it doesn't hide anyone.

**What would change at scale.** A minimum group size on every gold table
that's shown, so no row describes fewer than a set number of suppliers, and
access to supplier-level silver limited to the people who need it.

**In an interview.** Some suppliers are people, so the tables meant to be
shown never name a supplier. Concentration only returns a count and the top
ten's share, and the dashboard leaves out years so small that a total would
be one supplier's total. A test checks gold for any supplier name.

### Why gold is checked against silver

**Decision.** `notebooks/03_gold.py` reads the gold tables back after writing
them and compares, per department, the contracts and net value in each of
`spend_by_department_year`, `spend_by_category_band` and
`procurement_method_mix` with `silver.contracts`. If any line differs the run
stops.

**Why.** If a gold table drops a year or counts a contract twice, the run
fails before anyone builds a chart on it.

**Alternatives considered.** Relying on the unit tests alone, which run on
fixtures, not on the real data.

**What would change at scale.** The reconciliation would write its results to
a table on every run, so a mismatch has a history and can feed an alert.

**In an interview.** After gold is written, the notebook reads it back and
checks that contracts and net value match silver for every department. It's
the same reconciliation an accountant would do: if it doesn't add up, the run
stops before anyone sees a wrong chart.

### Why there is no budget against actual table

**Decision.** The planned budget against actual table was dropped.

**Why.** None of the four sources publish budgets, so there is nothing to
compare actual spend against. A table with a made-up or mismatched budget
would look like a finding without being one.

**Alternatives considered.** Bringing in budget figures from another
publication, which would need a key that matches these contract files, and
they don't have one.

**What would change at scale.** With a budget source that shares a key with
the contracts, such as a cost centre, the table would come back.

**In an interview.** I planned a budget against actual table and dropped it,
because none of the sources publish budgets. Building it with numbers that
don't match would look like an insight and be wrong.

## Governance (P1-D)

### Why comments and tags come from code

**Decision.** The comments on every table and gold column, and the four
tags, are written in `src/finpipe/governance.py` and applied by
`notebooks/04_governance.py`.

**Why.** Text typed into Catalog Explorer can't be reviewed in a PR, and it
may be lost without a trace when a table is replaced. In the repo it is
reviewed with the code it describes, and a test checks that every documented
gold column is a real column of the table as `gold.py` builds it, so a
renamed column fails CI.

Tags on every table:

| Tag | bronze | silver | gold |
|---|---|---|---|
| `layer` | `bronze` | `silver` | `gold` |
| `source` | `QLD contract disclosures` | same | same |
| `licence` | `CC BY 4.0` | same | same |
| `contains_sole_traders` | `true` | `true` | `false` |

`contains_sole_traders` is true on both silver tables. Quarantine has
supplier names and ABNs too, in its own columns and inside `_bronze_row`.

**Alternatives considered.** Typing comments into Catalog Explorer, or
accepting AI-generated comments there.

**What would change at scale.** With many tables, the comments would move to
a file per schema, and tag policies would limit which values a tag can take.

**In an interview.** Table and column descriptions live in the repo, so
they're reviewed with the code they describe and a test catches a comment
on a column that no longer exists. The `contains_sole_traders` tag tells
anyone browsing the catalog which tables can identify a person.

### Why the notebook compares before it writes

**Decision.** The notebook reads what the catalog holds now from
`information_schema` (tables, columns, table_tags), and `plan()` returns
only the statements for comments and tags that differ.

**Why.** Running `COMMENT ON` with the same text twice leaves the same
comment, but it can still add a version to the table's history. A second run
prints `0 statement(s) to run` and runs nothing. After running, the notebook
reads the catalog again and stops if anything still differs.

Tags whose keys aren't in `governance.py` are left alone, so a tag added by
hand stays. If a table is missing, the notebook stops and says to run 01 to 03
first.

Silver and gold are replaced on every run (`overwrite` with
`overwriteSchema`). Before this PR nobody had checked whether that clears
table and column comments, so the notebook was built not to depend on the
answer: run after 03_gold, it puts back whatever is gone. The job in P1-E
will run 04 after 03.

Result on Free Edition (22/12/2026): after 01 -> 02 -> 03, 04 printed
`0 statement(s) to run (0 comments and tags, 0 ABN mask)`. Overwriting
silver and gold keeps comments and tags, so 04 is a safety net.

**Alternatives considered.** Running every statement on every run, which
works but adds history for nothing and can't say whether anything changed.

**What would change at scale.** The same plan-then-apply idea is what the
Databricks Terraform provider does for grants and tags. With many tables I'd
consider it.

**In an interview.** The governance notebook works like a plan and apply: it
reads what the catalog has, runs only what differs, then checks again. A
second run does nothing, which is how I know it's idempotent, and it puts
back anything a table rebuild removed.

### Why the grants are a SQL file nobody runs yet

**Decision.** The grants are in `sql/grants.sql`, which records the design
and isn't run on Free Edition. A test reads it and checks the design.

**Why.** Free Edition has one user, and the groups `engineers` and `analysts`
may not exist there. A `GRANT` to a missing group fails, so a notebook that
ran `sql/grants.sql` would fail on every run. The file can be run in a
workspace that has the groups. The test checks that engineers get
`USE SCHEMA`, `SELECT` and `MODIFY` on bronze and silver and `SELECT` on
gold; analysts get `SELECT` on gold and nothing on bronze or silver; every
grant has a comment above it.

Two choices in it:

- Grants are on schemas, not tables, so a new department layout in bronze
  doesn't need a new grant.
- Engineers also get `READ VOLUME` and `WRITE VOLUME` on `bronze.landing`,
  because they upload the raw files. The brief didn't list it, but without it
  nobody but the owner could load a file.

`MODIFY` on bronze allows `DELETE` and `UPDATE`. Bronze stays append only
because the loader only appends; the grant doesn't enforce it. Setting
`delta.appendOnly = true` on the bronze tables would; that's a possible next
step.

**Alternatives considered.** Running the grants from the governance notebook
and letting them fail, or grants on each table.

**What would change at scale.** Groups would come from the organisation's
identity provider, a deploy step would apply the grants, and bronze would get
`delta.appendOnly = true`.

**In an interview.** Free Edition has one user and no groups, so the grants
are a reviewed SQL file with a test that checks who gets what. Analysts only
see gold. I also noted that `MODIFY` would let an engineer delete bronze
rows, so append only is a convention here and the table property is the next
step.

### The column mask on supplier_abn

**Decision.** `04_governance` puts a mask on
`silver.contracts.supplier_abn`: a SQL function,
`silver.mask_supplier_abn`. Members of `engineers` see the ABN. Anyone else
sees `[masked]` where there is an ABN and null where the source published
none.

**Why.** A mask that returned null for everyone would make a hidden ABN look
like one that was never published.

`02_silver` replaces `silver.contracts` on every run. Before the first run
in Databricks it wasn't known whether that would remove the mask or fail
because the mask was there, so the mask is part of the plan, like the
comments. (On Free Edition it does neither; see the results below.) The
notebook reads `information_schema.column_masks` and
`information_schema.routines`, and `mask_plan()` returns:

- `CREATE OR REPLACE FUNCTION` when the function is missing or is an older
  version. The function's comment ends with a fingerprint of its body
  (`Body` and 12 hex characters). The catalog may store the body in its own
  format, but it keeps the comment as written, so comparing comments says
  whether the function is this version.
- `SET MASK` when the column has no mask or another one, for example after
  02_silver has replaced the table.
- Nothing when both are in place, so a second run changes nothing.

The mask statements are counted with the comments and tags in the
`statement(s) to run` line. They run after the comments and tags, in a `try`
block: if Free Edition refuses, the notebook prints the error and still
succeeds, because the comments and tags matter more than the mask. If the
two `information_schema` views can't be read, the notebook says so and runs
the mask statements every time, which is safe but isn't idempotent. The
check after it prints counts only, never an ABN.

Run order: `01_bronze` -> `02_silver` -> `03_gold` -> `04_governance`. Each
notebook's header says so, and a test checks it. On Free Edition the mask
survives a silver rebuild, so ABNs are not unmasked between 02 and 04. In a
workspace where a rebuild did remove it, they would be until 04 ran; the
job in P1-E runs 04 straight after 03 for that reason.

Outcome of the first run in Free Edition (22/12/2026):

- Comments and tags were applied, and the check after the run found nothing
  left to change. The `licence` tag value `CC BY 4.0`, with its spaces and
  dot, was accepted.
- The mask works. As the workspace's only user, who isn't in `engineers`,
  `silver.contracts.supplier_abn` showed 131 masked, 8060 null
  (not_published) and 0 visible.
- Reading the mask state failed. Free Edition's
  `information_schema.column_masks` has only `table_catalog`,
  `table_schema`, `table_name`, `column_name`, `mask_name` and
  `using_columns`. There is no `mask_catalog` or `mask_schema`, so the query
  failed with `UNRESOLVED_COLUMN`. The notebook caught the error and, as
  designed, ran the mask statements without knowing the state. That is how
  the mask went on.

The query now reads `table_catalog` and `mask_name`. The failed run didn't
show whether `mask_name` holds the full three-part name or only the
function's name, so `mask_full_name()` handles both: a bare name is taken
to be in the masked table's catalog and schema, `schema.name` in the table's
catalog, and backticks are removed. A test covers each form.

Outcome of the second run, on commit d513e8a (22/12/2026), after
01 -> 02 -> 03 with the mask on:

- 02_silver ran with the mask on. Overwriting `silver.contracts` neither
  failed nor removed the mask.
- 04 printed `0 statement(s) to run (0 comments and tags, 0 ABN mask)` and
  `ABN mask: on silver.contracts.supplier_abn`. It read the mask state this
  time, and `mask_full_name()` matched whatever form `mask_name` holds, so
  the plan was empty.
- The counts were unchanged: 131 masked, 8060 null, 0 visible.

So on Free Edition, overwriting silver and gold keeps comments, tags and
the column mask, and 04 is a safety net. It stays in the run order in case
a later Databricks version, or another workspace, behaves differently.
02_silver doesn't need to drop the mask before it writes.

What the mask doesn't cover, even when it works:

- `silver.contracts_quarantine` has the same ABNs in `supplier_abn`,
  `raw_supplier_abn` and inside the JSON in `_bronze_row`.
- `bronze.contracts_energy` has them as published.

For analysts the grants are what keeps these out of reach: they have nothing
on bronze or silver. The mask matters for someone who can read silver but
isn't an engineer, which this design doesn't have yet. It's here to show the
mechanism, and to find out whether Free Edition allows it.

While the mask is on, the workspace's only user isn't in `engineers`, so they
see `[masked]` too. Gold doesn't use ABNs (suppliers are matched on name), so
gold is unaffected. To remove it:
`ALTER TABLE workspace.silver.contracts ALTER COLUMN supplier_abn DROP MASK`.

**Alternatives considered.** A mask that returns null for everyone, a view
that leaves the column out, or dropping ABNs from silver.

**What would change at scale.** One policy for every column tagged as
personal, instead of one mask per column, and the same protection on
quarantine and bronze, which this mask doesn't reach.

**In an interview.** I masked the ABN column so only engineers see it, and
others see `[masked]` or null, so they can still tell hidden from never
published. The first run taught me Free Edition's `column_masks` view has
fewer columns than I expected; the notebook caught the error and still
applied the mask, and the fix is tested. I'm also clear about what the mask
doesn't cover: quarantine and bronze rely on the grants.

### Why the dashboard compares departments, not years

**Decision.** The dashboard shows one total per department, and for
concentration each department's main reporting year (the one with the most
suppliers).

**Why.** `dashboards/queries.sql` now holds the four queries the dashboard
runs, copied from it. The P1-C queries charted net spend and supplier
concentration over financial years. Each department's file covers a
different period, so a line over years showed when files were published, not
a trend. The design, the build steps and a check value for every query are in
`docs/DASHBOARD.md`. Every check value there matches gold built locally from
the four raw files.

Query 4 uses `QUALIFY`, which Databricks SQL has and open source Spark 4.0
doesn't, so the local check skips it. The same query written as a subquery
gave the check values in DASHBOARD.md.

**Alternatives considered.** The P1-C line charts over financial years, with
a note about the different periods.

**What would change at scale.** With several years of files from every
department, a trend over years would mean something, and the line charts
could come back.

**In an interview.** My first charts showed spend over years, and then I
realised each department's file covers a different period, so the line
showed publishing dates. I switched to comparing departments, and every
dashboard number has a check value I worked out from the raw files.

## Job (P1-E)

### Why weekly, on Sunday at 16:00

**Decision.** The job runs once a week, on Sunday at 16:00
`Australia/Brisbane` (`0 0 16 ? * SUN`).

**Why.** The sources don't change often. Departments publish contract
disclosure reports a few times a year, and new files are uploaded to the
landing volume by hand. A daily run would rebuild the same tables six days
out of seven. With a weekly run, a file uploaded during the week reaches
gold on Sunday.

The run is at 16:00 because that time suits me: if a run fails, the email
arrives when I can act on it. The time zone is `Australia/Brisbane`, not
UTC, so the schedule reads as local time. Brisbane has no daylight saving,
so the run stays at 16:00 all year.

**Alternatives considered.** A daily run, which would mostly rebuild the
same tables. An early morning run, the usual slot for batch jobs, would send
a failure email that sits unread for hours. 10:00 was the setting before
this one.

**What would change at scale.** With files arriving often, I'd trigger the
job when a file lands in the volume instead of on a clock. Failure alerts
would go to a team channel or an on-call rota, and the run time would be set
by when reports are needed.

**In an interview.** The data changes a few times a year, so a weekly run is
enough, and a file uploaded during the week is in gold by Sunday. I picked
16:00 Brisbane time, when I can act on a failure email the same day.
Brisbane has no daylight saving, so that time never moves.

### Why serverless

**Decision.** Every task runs on serverless compute with Notebook
Environment.

**Why.** Free Edition only offers serverless compute, so there's no cluster
to choose. It suits four short notebooks that run once a week and sit idle
in between. Every task uses Notebook Environment, so no task sets a cluster
or an `environment_key`: a notebook task on serverless uses the environment
in the notebook's own header, the one place it's pinned (see "Why the
environment is pinned in each notebook's header"). The job and the
interactive runs use the same environment.

**Alternatives considered.** None on Free Edition. Elsewhere, a job cluster
sized for the work.

**What would change at scale.** I'd compare the cost per run of serverless
with a job cluster, and watch how long each task takes from run to run.

**In an interview.** Free Edition only has serverless, but it also fits: four
short notebooks once a week, with nothing to keep running in between. The
job uses each notebook's own environment, so a scheduled run and an
interactive run behave the same.

### Why one retry per task

**Decision.** Each task gets one retry after 5 minutes, and serverless
auto-optimization is off. No task has its own timeout; the 2 hour job
timeout stops a run that hangs.

**Why.** Serverless runs can fail for reasons that have nothing to do with
the code, such as compute that doesn't start in time. One retry after 5
minutes covers that. More retries would mostly repeat a real failure, like a
file in a new layout or a reconciliation that doesn't add up, and delay the
email that says so.

A retry is safe because every notebook is safe to run twice. Bronze skips
files it has already loaded, a Delta append either commits or doesn't, and
silver, gold and governance rebuild from what's upstream.

Serverless auto-optimization is off. Left on, Databricks can retry a
failed task by itself, on top of the retry set here. With it off, the job
does exactly what this file and the README say: one retry, then the email.

The first run took about 2 minutes, with tasks between 14.3 and 40.7
seconds. The UI job has no task timeouts, so the 2 hour job timeout is what
stops a run that hangs, retries included. It leaves a lot of room.

**Alternatives considered.** No retries, three or more retries, or leaving
auto-optimization on and letting Databricks decide. The first version of
`databricks.yml` also gave each task a 30 minute timeout with no retry on
timeout. The UI job doesn't set task timeouts, so the file no longer does
either.

**What would change at scale.** Retries per task, by what fails: more for a
task that reads from a flaky outside source, none for one that isn't safe
to run twice. Each task would get a timeout based on its measured run
times, so a stuck task fails in minutes instead of holding the run for two
hours.

**In an interview.** One retry covers the platform failing to start compute.
More would mostly repeat a real data problem and delay the email. Retrying
is only safe because every notebook is idempotent, and I turned
auto-optimization off so the job does exactly what the config says.

### Why a 10-minute run-duration warning

**Decision.** The job has a duration warning at 10 minutes
(`RUN_DURATION_SECONDS` greater than 600 in `databricks.yml`), on top of the
2 hour job timeout. It sends an email, like a failure does.

**Why.** A normal run takes about 2 minutes. No task has its own timeout, so
without a warning, a run stuck in one task would go unnoticed until the 2
hour timeout ended it. At 10 minutes a run has taken five times its usual
length, which means something has changed: a much bigger file, compute that's
slow to start, or a stuck task. The warning only flags the run; it doesn't stop
it, so a slow run that's still doing real work can finish.

**Alternatives considered.** A timeout on each task, which stops the run
instead of flagging it, or a lower job timeout. Either would end a run that
might have finished. A warning closer to 2 minutes would go off on ordinary
variation in serverless start-up time.

**What would change at scale.** The threshold would follow measured run
times, for example a multiple of the usual duration, and each task would get
its own timeout. The warning would go to a team channel and feed a record of
run times, so a slow drift shows up before it becomes a failure.

**In an interview.** A normal run takes about 2 minutes, so I set a warning at
10 minutes, five times normal. It tells me something has changed long before
the 2 hour timeout would stop the run, and it doesn't kill a run that's
slow but still working.

### Why the job runs from GitHub

**Decision.** Each task's source is Git provider: every run checks out
`main` from GitHub and runs the notebooks from there.

**Why.** Only code that went through a pull request and passed CI reaches
`main`, so the scheduled run only uses code that passed CI. A merged change
reaches the next run on its own. With Workspace as the source, the job would
run whatever the Git folder held, which could be an old pull or a branch
checked out for testing.

With a Git source, notebook paths are relative to the repo root and leave
out `.py` (`notebooks/01_bronze`).

**Alternatives considered.** Workspace as the source, running the Git
folder's current checkout.

**What would change at scale.** I'd point the job at a release tag instead
of `main`, so a release is a deliberate step, and deploy the job itself from
CI.

**In an interview.** The job always runs `main` from GitHub, and `main` only
changes through a PR that passed CI. A merged change is live at the next run
with nothing to deploy, and a branch I'm testing in the workspace can't
reach the schedule.

### Why the job was made in the UI, not deployed from the bundle

**Decision.** The live job was created in the Jobs UI. `databricks.yml`
records the same settings and isn't deployed.

**Why.** The plan was to deploy `databricks.yml` with the Databricks CLI,
but its install was flagged as untrusted. I didn't install it and created
the job in the Jobs UI instead. `databricks.yml` still records the same
settings, so the job is written down as code and `tests/test_job.py` can
check it. A deployed copy next to the UI job would be a second job, and two
jobs can run at the same time even with a limit of one concurrent run each.

If the job changes in the UI, `databricks.yml` and the README's "How it
runs" table change in the same pull request. That happened once already
(23/12/2026): the UI job has no task timeouts and no job parameter, so the
file dropped both. Each notebook's `catalog` widget defaults to
`workspace`, which is what the parameter would have passed.

**Alternatives considered.** Installing the CLI anyway, or creating the job
in the UI and also deploying the bundle.

**What would change at scale.** CI would deploy the bundle with a service
principal, and the hand-made job would be deleted, so the file would be the
only source of the job.

**In an interview.** When the CLI install was flagged as untrusted, I didn't
work around the warning; I built the job in the UI and kept the bundle as a
tested record of its settings. I didn't deploy both, because two copies of a
job can overlap even with a concurrency limit of one.

### Why the bundle has no host and no email

**Decision.** `databricks.yml` names no workspace, user or token.

**Why.** The CLI takes the workspace from the login made with
`databricks auth login`, and the failure email is
`${workspace.current_user.userName}`, the person who deploys. Each reader
can deploy it to their own workspace without editing the file, and the repo
holds nothing personal. A test fails if a host, token or email address
appears in the file.

**Alternatives considered.** Writing the workspace URL and my email into the
file.

**What would change at scale.** Targets for each environment with a service
principal, and failure emails to a team address instead of the deployer.

**In an interview.** The bundle has no workspace URL, token or email, so
anyone can deploy it to their own workspace and the public repo holds
nothing personal. A test fails if one appears.

### Why images are stripped chunk by chunk

**Decision.** `scripts/image_metadata.py` copies only the PNG chunks it
knows hold pixels or colour information and drops the rest, without
decoding the image.

**Why.** A PNG is a list of chunks. EXIF lives in `eXIf`, XMP and other text
in `tEXt`, `zTXt` and `iTXt`, and the save time in `tIME`. macOS screenshots
carry several of these. The script never decodes or re-encodes the image, so
there is no quality setting or palette to get wrong. The pixel data is byte
for byte the same, and a test checks that.

The portfolio site recently had a bug from quality and palette options on
its images. CI also fails on a palette or greyscale PNG in `docs/images`,
and on any file there that isn't a PNG, so a JPEG's EXIF can't get in.

**Alternatives considered.** Re-encoding with an image library such as
sharp, which is how the screenshots were first stripped, or `exiftool`.

**What would change at scale.** A pre-commit hook running the same check, so
a screenshot with metadata never reaches a commit.

**In an interview.** Screenshots carry metadata, so CI checks every image. I
strip it by dropping PNG chunks instead of re-encoding, so nothing can lower
the quality or change the palette, which had caused a bug on my portfolio
site. A test proves the pixels are unchanged.

### Photon fallback in silver's window checks

**Decision.** Silver's window expressions stay as they are for now, though
Databricks flagged them on the job's first run (23/12/2026).

**Why.** Photon is the query engine Databricks runs on serverless compute.
It's written in C++ and processes data in batches of columns, which makes
most SQL and DataFrame work faster than Spark's original engine on the Java
virtual machine. Photon doesn't support every expression. When a query uses
one it doesn't, that part of the work falls back to the original engine, and
the data is converted between the two at the boundary.

On the first run, the query details for silver's write said "Rewrite the
query to use photon-supported expressions for Window". The numbers from the
same page:

| | |
|---|---|
| Rows read | 8,579 |
| Rows written | 8,191 |
| Wall-clock time | 9.1 s |
| Task time | 2.55 s |
| Task time in Photon | 54% |

The message names Window but not the expression. Silver's write uses three
window expressions, all in the code that `check()` in `silver.py` runs:

- `abn_published_by_source()` in `silver.py`: `max` of a true/false value
  (is the ABN filled?) over each source file
  (`Window.partitionBy("_bronze_table", "_source_file")`).
- `duplicate_contract()` in `rules.py`: `row_number()` and
  `first("_source_file")` over the 11 `BUSINESS_FIELDS`, ordered by
  `_loaded_at`, `_source_file` and `_bronze_row`.
- `is_variation()` in `rules.py`: `size(collect_set(struct(award_date,
  contract_value)))` over each department and contract ID.

`row_number()` and `max` are the most common window functions. The likelier
causes are `collect_set` of a struct, which builds an array of structs for
every row, and `first()` over an ordered window. I haven't confirmed which
one: the query profile in Databricks shows which Window step ran outside
Photon, and that's the first thing to check before changing anything.

It stays as it is at this size. The whole task took 2.55 s, and the 46% not
in Photon is about 1.2 s once a week. Most of the 9.1 s is not task time at
all. These window checks decide which rows go to quarantine, and they have
tests. A rewrite to save a second would risk changing which rows land there.

**Alternatives considered.** Rewriting the window checks now, or using
Databricks' AI "Optimize query" button. I didn't use the button: whatever it
changed would be made in Databricks, outside the pull request and the tests.
The job runs the notebooks from `main` on GitHub anyway, so an edit made in
the workspace wouldn't even reach the scheduled run.

**What would change at scale.** At millions of rows, the fallback and the
data conversion would cost real time. I'd first find the flagged expression
in the query profile, then rewrite it with Photon-supported expressions. For
`is_variation`, a `groupBy` on department and contract ID that counts
distinct value and date pairs, joined back to the rows. For
`duplicate_contract`, ranking on a hash of the business fields. Then I'd
measure before and after on the same data (wall-clock time, task time and
the share in Photon) and keep the rewrite only if the tests still pass and
the numbers improve.

**In an interview.** On the job's first run, Databricks told me part of
silver's window logic couldn't run in Photon, its fast engine, and fell back
to the slower one. At 8,579 rows that costs about a second a week, so I
wrote down the likely cause and left code with good tests alone. At millions
of rows I'd find the exact expression in the query profile, rewrite it in a
branch with the tests, and measure before and after, instead of pressing the
AI optimize button and changing the job outside review.

### What invalid_abn found in the Energy file

**Decision.** `invalid_abn` stays an error. The 5 Energy rows it caught stay
in quarantine; silver doesn't try to repair their ABNs.

**Why.** On the job's first run, the quarantine summary showed 5 Energy rows
under `invalid_abn`. A count of their shapes in the raw file (digits only,
no values) shows what happened at the source:

| Energy ABNs | Rows |
|---|---|
| Filled | 136 |
| 11 digits, pass the ATO checksum | 131 |
| 11 digits, fail the checksum | 1 |
| 10 digits | 4 |

Every filled ABN is written with thousands separators, like `99,999,999,999`.
That's how a spreadsheet shows a number, not an identifier, so the
department's spreadsheet stored the ABN column as numbers. Four of the
invalid ones have only 10 digits, which no real ABN has. The file doesn't
say which digit is missing. `invalid_abn` caught a problem in the
department's export, and the 131 that pass are the 131 the column mask
shows as masked.

**Alternatives considered.** Padding a 10-digit value to 11, or guessing the
missing digit until the checksum passes. Either would give an ABN that looks
right and may belong to someone else. Downgrading the rule to a warning
would let those values into silver, where something could join on them.

**What would change at scale.** Quarantine reasons would go back to the
publisher as a regular report, with a request to export ABNs as text. A
count of `invalid_abn` per source on each run would show when a new file
brings the problem back.

**In an interview.** The ABN check quarantined five Energy rows, and when I
looked at their shape, four had only ten digits and every ABN in the file had
thousands separators. That told me the department's spreadsheet had stored
ABNs as numbers, so the problem was in their export, not in my pipeline. I
didn't guess the missing digits, because a guessed ABN could match a
different business.

### Known gap: raw ABNs in quarantine

**Decision.** For now, `silver.contracts_quarantine` keeps the published
ABNs, in its reason text and `_bronze_row` as well as its ABN columns. The
grants keep analysts away from it.

**Why.** The column mask covers `silver.contracts.supplier_abn` only (see
"The column mask on supplier_abn"). In quarantine, the `invalid_abn` reason
quotes the ABN as published, and `_bronze_row` holds the whole published
row, ABN included. Analysts have no grant on bronze or silver, so they can't
reach either table. The gap is contained by the access design, not closed.
The quarantine screenshot in the README comes from a query that writes its
own reason and leaves the ABN out.

**Alternatives considered.** Masking every ABN-bearing column in quarantine
now, or taking the ABN out of the reason text now. With one user and no
analyst groups on Free Edition, neither changes who can see an ABN today,
and the reason text is what someone fixing the source needs to read.

**What would change at scale.** Reason text would describe the problem
without quoting the value ("10 digits" instead of the number itself), and
`_bronze_row` and the quarantine ABN columns would get masks like
`supplier_abn` in silver. A rule that every column tagged as personal has a
mask would catch the next one.

**In an interview.** My mask covers the ABN column in silver, but quarantine
still holds raw ABNs in the reason text and the copy of the raw row. Today
that's contained, because analysts can't read silver at all. At scale I'd
keep values out of reason messages and mask the raw-row column too.
