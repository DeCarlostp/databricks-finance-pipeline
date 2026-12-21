-- Queries for the Databricks SQL dashboard. Gold tables only.
--
-- Catalog: workspace (the Free Edition default). Change it here if the
-- pipeline runs in another catalog.
-- Format money in the widgets as AUD with 2 decimals, and shares as percent.
-- No query returns a supplier name: gold has none.


-- 1. Net spend by department and financial year
-- Chart: grouped bars, x = financial_year, y = net_value, colour = department.
-- credits are negative, so net_value = gross_value + credits.
SELECT
  department,
  financial_year,
  contracts,
  gross_value,
  credits,
  net_value,
  value_not_stated
FROM workspace.gold.spend_by_department_year
ORDER BY department, financial_year;


-- 2. Contracts by size band
-- Chart: bars, x = size_band (sorted by size_band_order), y = contracts,
-- colour = department. All years and categories together.
SELECT
  department,
  size_band,
  size_band_order,
  SUM(contracts) AS contracts,
  SUM(total_value) AS total_value
FROM workspace.gold.spend_by_category_band
GROUP BY department, size_band, size_band_order
ORDER BY department, size_band_order;


-- 3. Limited tender share by department
-- Chart: bars, x = department, y = limited_share_of_contracts. Show the
-- coverage text with the chart (a label or tooltip): it says what the share
-- is of.
-- Coverage: most rows don't publish a procurement method (8,123 of 8,579 in
-- the raw files, 94.7%), and no other column fills the gap. The shares are of
-- the contracts that do publish one; method_published_share sits next to them
-- to say how many that is. Value shares use gross value (positive values
-- only), as in gold. Only "Limited" counts; "Limited Market" is kept as
-- published. See docs/DECISIONS.md.
WITH totals AS (
  SELECT
    department,
    SUM(contracts) AS contracts,
    SUM(contracts) FILTER (WHERE procurement_method <> 'Not published')
      AS method_published,
    COALESCE(SUM(contracts) FILTER (WHERE procurement_method = 'Limited'), 0)
      AS limited_contracts,
    SUM(gross_value) FILTER (WHERE procurement_method <> 'Not published')
      AS method_published_gross_value,
    COALESCE(
      SUM(gross_value) FILTER (WHERE procurement_method = 'Limited'), 0
    ) AS limited_gross_value
  FROM workspace.gold.procurement_method_mix
  GROUP BY department
)
SELECT
  department,
  contracts,
  method_published,
  CAST(ROUND(TRY_DIVIDE(method_published, contracts), 4) AS DECIMAL(5, 4))
    AS method_published_share,
  limited_contracts,
  CAST(ROUND(TRY_DIVIDE(limited_contracts, method_published), 4)
    AS DECIMAL(5, 4)) AS limited_share_of_contracts,
  CAST(ROUND(TRY_DIVIDE(limited_gross_value, method_published_gross_value), 4)
    AS DECIMAL(5, 4)) AS limited_share_of_value,
  FORMAT_STRING(
    'Share of the %d of %d contracts (%.1f%%) that publish a procurement method',
    method_published,
    contracts,
    ROUND(100 * TRY_DIVIDE(method_published, contracts), 1)
  ) AS coverage
FROM totals
ORDER BY department;


-- 4. Supplier concentration
-- Chart: lines, x = financial_year, y = top_10_share_of_value,
-- colour = department.
-- Only years with more than 10 suppliers: with 10 or fewer the top 10 is every
-- supplier and the share is always 1. This also leaves out the years with one
-- or two contracts (older contracts disclosed in a later report).
SELECT
  department,
  financial_year,
  distinct_suppliers,
  top_10_share_of_value
FROM workspace.gold.supplier_concentration
WHERE distinct_suppliers > 10
ORDER BY department, financial_year;
