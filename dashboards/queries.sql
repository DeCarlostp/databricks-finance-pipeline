-- The four datasets the Databricks SQL dashboard runs, one per chart. Gold
-- tables only. They are copied exactly from the dashboard; docs/DASHBOARD.md
-- says why each is shaped this way and how the dashboard is built.
--
-- Catalog: workspace (the Free Edition default). Change it here if the
-- pipeline runs in another catalog.
-- Format money in the widgets as AUD with 2 decimals.
-- No query returns a supplier name: gold has none.
--
-- Query 4 uses QUALIFY, which Databricks SQL has and open source Spark 4.0
-- doesn't, so scripts/check_gold_on_raw.py skips it locally.
--
-- Check values come from the four files in data/raw (docs/SOURCES.md).


-- 1. Net spend by department
-- Chart: bars, one per department, y = net_value.
-- One total per department, not per year: each file covers a different
-- period, so years aren't comparable across departments.
-- Check: Housing 1,941,246,937.00; all four add to 2,439,543,143.25.
SELECT
  department,
  SUM(contracts)   AS contracts,
  SUM(gross_value) AS gross_value,
  SUM(credits)     AS credits,
  SUM(net_value)   AS net_value
FROM workspace.gold.spend_by_department_year
GROUP BY department
ORDER BY net_value DESC;


-- 2. Value by size band
-- Chart: stacked bars, x = department, y = total_value, colour = size_band.
-- The number in front of each band ("1. Under $10k" to "5. $10M+") sorts the
-- legend by size. size_band_order >= 3 leaves out credits and $0 standing
-- offer arrangements.
-- Check: Housing "5. $10M+" is 13 contracts and 1,102,885,471.
SELECT
  department,
  CONCAT(size_band_order - 2, '. ', size_band) AS size_band,
  SUM(contracts)   AS contracts,
  SUM(total_value) AS total_value
FROM workspace.gold.spend_by_category_band
WHERE size_band_order >= 3
GROUP BY department, size_band, size_band_order
ORDER BY department, size_band_order;


-- 3. Limited tender share
-- Chart: bars, y = limited_pct, with the coverage (published_pct, label)
-- shown next to it.
-- Coverage: only 456 of 8,579 raw rows (5.3%) publish a procurement method,
-- and no other column fills the gap. limited_pct is a share of the contracts
-- that publish one. Only "Limited" counts; "Limited Market" is kept as
-- published. See docs/DECISIONS.md.
-- Check: Housing 43.9% of 312 published (of 4,947); Police 41.4% of 70;
-- Environment 21.2% of 52; Energy 10.5% of 19.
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
ORDER BY limited_pct DESC;


-- 4. Supplier concentration
-- Chart: bars, one per department, y = top_10_pct.
-- Each department's main reporting year: the one with the most suppliers.
-- Suppliers are matched on name; no supplier is named.
-- Check: Energy 68.6, Housing 64.2, Police 42.2, Environment 27.8.
SELECT
  department,
  financial_year,
  distinct_suppliers,
  ROUND(100 * top_10_share_of_value, 1) AS top_10_pct,
  CONCAT(department, ' ', financial_year, ' (', distinct_suppliers, ' suppliers)') AS label
FROM workspace.gold.supplier_concentration
QUALIFY ROW_NUMBER() OVER (PARTITION BY department ORDER BY distinct_suppliers DESC) = 1
ORDER BY top_10_pct DESC;
