# Dashboard: design and build

How the Databricks dashboard *Queensland contract disclosures: gold* was designed, built and checked, and the steps taken for its second version.

## Who it's for and what it must answer

The reader is someone who wants the shape of Queensland Government contract spending at a glance: a finance analyst, a reviewer, an interviewer. The dashboard answers four questions:

1. How much did each department contract, net of credits?
2. Is that money spread across many small contracts or a few big ones?
3. How often is a limited tender used, where we can tell?
4. How concentrated is each department's spending among its suppliers?

## Rules the design follows

Each rule comes from something the data showed during the build.

| Rule | Why |
|---|---|
| Gold tables only | The three gold tables that split silver into groups reconcile to it to the cent, checked on every run of `03_gold`. Supplier concentration has no total to reconcile; its numbers were checked against the raw files. |
| Compare departments, not years | Each department's file covers a different period (Police 2023-24, Housing and Environment mostly 2024-25, Energy mostly 2023-24). A line over years would show when the files were published, not a trend. |
| Show coverage next to any share | Only 456 of 8,579 raw rows (5.3%) publish a procurement method. A limited tender share without its coverage would mislead. |
| No supplier names | Some suppliers may be sole traders. Gold holds counts and shares only. |
| $0 standing offers stay out of value charts | 84 Environment contracts are standing offer arrangements with no stated value. They count as contracts, but gold leaves them out of averages and the size-band chart leaves them out too. |
| Credits are netted | Negative values are credits or reduced variations. Net value includes them; the size-band chart leaves them out. |

## Datasets

Four SQL datasets, each on one gold table and shaped for one chart. These are the queries the dashboard runs, and `dashboards/queries.sql` holds the same four.

### 1. Net spend by department

```sql
SELECT
  department,
  SUM(contracts)   AS contracts,
  SUM(gross_value) AS gross_value,
  SUM(credits)     AS credits,
  SUM(net_value)   AS net_value
FROM workspace.gold.spend_by_department_year
GROUP BY department
ORDER BY net_value DESC
```

One total per department instead of one per year, because the years aren't comparable across files. Check: Housing 1,941,246,937.00; all four add to 2,439,543,143.25.

### 2. Value by size band

```sql
SELECT
  department,
  CONCAT(size_band_order - 2, '. ', size_band) AS size_band,
  SUM(contracts)   AS contracts,
  SUM(total_value) AS total_value
FROM workspace.gold.spend_by_category_band
WHERE size_band_order >= 3
GROUP BY department, size_band, size_band_order
ORDER BY department, size_band_order
```

The number in front of each band ("1. Under $10k" to "5. $10M+") makes the legend sort by size instead of alphabetically. `size_band_order >= 3` leaves out credits and $0 standing offers. Check: Housing "5. $10M+" is 13 contracts and 1,102,885,471.

### 3. Limited tender share

```sql
WITH totals AS (
  SELECT
    department,
    SUM(contracts) AS contracts,
    SUM(contracts) FILTER (WHERE procurement_method <> 'Not published') AS method_published,
    COALESCE(SUM(contracts) FILTER (WHERE procurement_method = 'Limited'), 0) AS limited_contracts
  FROM workspace.gold.procurement_method_mix
  GROUP BY department
)
SELECT
  department,
  contracts,
  method_published,
  limited_contracts,
  ROUND(100 * TRY_DIVIDE(limited_contracts, method_published), 1) AS limited_pct,
  ROUND(100 * TRY_DIVIDE(method_published, contracts), 1) AS published_pct,
  CONCAT(department, ' (', method_published, ' of ', contracts, ' publish a method)') AS label
FROM totals
ORDER BY limited_pct DESC
```

Check: Housing 43.9% of 312 published (of 4,947); Police 41.4% of 70; Environment 21.2% of 52; Energy 10.5% of 19.

### 4. Supplier concentration

```sql
SELECT
  department,
  financial_year,
  distinct_suppliers,
  ROUND(100 * top_10_share_of_value, 1) AS top_10_pct,
  CONCAT(department, ' ', financial_year, ' (', distinct_suppliers, ' suppliers)') AS label
FROM workspace.gold.supplier_concentration
QUALIFY ROW_NUMBER() OVER (PARTITION BY department ORDER BY distinct_suppliers DESC) = 1
ORDER BY top_10_pct DESC
```

Each department's main reporting year (the one with the most suppliers), so there is one bar per department. Check: Energy 68.6, Housing 64.2, Police 42.2, Environment 27.8.

## Version 1: what was built

1. **Data tab:** the four datasets above, each run and checked against the numbers listed.
2. **Title text box** across the top: rows in, rows reported, rows quarantined, the reconciliation, and the "compare departments, not years" warning.
3. **Net contract value by department:** bar chart, X = department, Y = net_value. Description: each file covers a different period.
4. **Where the money goes, by contract size:** stacked bar, X = department, Y = total_value, colour = size band. Description: Housing's 13 contracts of $10M+ make up 57% of its value.
5. **Limited tender share, where a method is published:** bar chart, Y = limited_pct. Description lists the coverage for each department.
6. **How concentrated is spending?:** bar chart, Y = top_10_pct. Description: main reporting year, no supplier names.
7. **Published** with the default shared data permission (single-user workspace). *Materialize datasets* was left off: it adds a daily scheduled refresh, and gold only changes when the pipeline runs.

Clicking a bar applies a cross-filter (for example "Department: Police") that dims the other charts. This happened during the build. Clear it with the ✕ on the filter chip, or *Reset all to default*, before taking screenshots.

## Version 2: polish

All steps are done except step 4, the custom theme. Each step is small and can be checked on its own. All of it uses built-in features; there are no plugins for Databricks dashboards.

### Step 1. Headline counters (done)

Add a row of **Counter** widgets under the title, so readers see the key numbers first.

| Counter | Dataset | Value |
|---|---|---|
| Net contract value | Net spend by department | SUM(net_value), currency, 2 significant figures ($2.44B) |
| Contracts reported | Net spend by department | SUM(contracts) (8,191) |
| Rows quarantined | Text, or a small dataset on `silver.contracts_quarantine` | 388 |
| Departments | Net spend by department | COUNT(department) (4) |

Then shrink the title box to fit its text.

Built with three counters: net contract value ($2.44B), contracts reported (8,191) and departments (4). The title line already gives the 388 quarantined rows, so there is no fourth counter.

### Step 2. Horizontal, sorted, labelled bars (done)

For charts 1, 3 and 4:
- Swap the axes (the ⇅ button between X and Y) so bars run horizontally. Department names read more easily.
- Sort by value, largest first.
- Turn **Labels** on, so each bar shows its number and the axis matters less.

### Step 3. Chart 2 as shares (done)

Switch the size-band chart to **100% stacked** (normalised). Each department's bar then shows the share of its value by contract size, so Housing's 57% in $10M+ is visible next to Energy's much smaller total. Chart 1 already shows the absolute amounts.

### Step 4. A theme that matches the portfolio (not done yet)

**Settings and themes** (bottom right of the editor) → create a custom theme:
- Single-series charts: `#0A84FF` (the portfolio site's accent).
- Size bands: one sequential blue scale, light for small contracts to dark for $10M+, so size reads as depth instead of five unrelated colours.
- Keep the dark background, and check text contrast stays at 4.5:1 or better.

### Step 5. Number formats and axis names (done)

- Value axes: currency, abbreviated ($1.9B, $500M).
- Share axes: percent, one decimal.
- Rename axis fields to plain words: "Net contract value", "Contract value", "% limited tender", "% of value to top 10 suppliers".

As built: the value axis is abbreviated currency, named "Net Value". The two share charts show plain numbers with one decimal and "%" in the axis name. The size-band chart labels its segments with two decimals, on an axis named "% of Contract value".

### Step 6. Republish and screenshot (done)

1. Clear any cross-filters.
2. **Publish** again (same settings as version 1).
3. Take a full screenshot of the published view and one close-up per chart.
4. Save them in `docs/images/` for the README and the portfolio site.

## Version 2: the published charts

The README has the full view.

### Net contract value by department

![Horizontal bar chart of net contract value by department, largest first: Housing $1.94B, Police $332.41M, Environment $141.15M, Energy $24.73M.](images/net_contract_value.png)

### Where the money goes, by contract size

![100% stacked bar chart of each department's contract value by size band. Contracts of $10M+ make up 56.81% of Housing's value and 12.41% of Police's. Energy and Environment have no $10M+ contracts: most of their value is in the $100k-1M and $1M-10M bands.](images/where_the_money_goes.png)

### Limited tender share, where a method is published

![Horizontal bar chart of the limited tender share among contracts that publish a procurement method: Housing 43.9% (312 of 4,947 publish a method), Police 41.4% (70 of 2,151), Environment 21.2% (52 of 931), Energy 10.5% (19 of 162).](images/limited_tender_share.png)

### How concentrated is spending?

![Horizontal bar chart of the share of each department's value that goes to its 10 largest suppliers in its main reporting year: Energy 68.6%, Housing 64.2%, Police 42.2%, Environment 27.8%. No supplier names are shown.](images/how_concentrated_is_spending.png)

## Checks before each publish

- Every number on the dashboard matches the check values in *Datasets* above.
- No supplier name appears anywhere, including tooltips.
- The coverage line is visible on the limited tender chart.
- No cross-filter is active.
- Materialize datasets is still off.

## What comes next

The published dashboard is private to the workspace, so reviewers only see screenshots. The portfolio site will redraw the same four charts from a small JSON export of the gold tables, in the site's design and with hover tooltips. It stays static, at no cost, with no live connection to Databricks and no supplier names.
