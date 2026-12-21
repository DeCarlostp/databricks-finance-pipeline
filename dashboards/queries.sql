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
-- Chart: bars, x = department, y = limited_share_of_contracts.
-- Most rows don't publish a procurement method, so the shares are of contracts
-- that do; method_published_share says how many that is. Value shares use
-- gross value (positive values only), as in gold.
SELECT
  department,
  SUM(contracts) AS contracts,
  SUM(contracts) FILTER (WHERE procurement_method <> 'Not published')
    AS method_published,
  COALESCE(SUM(contracts) FILTER (WHERE procurement_method = 'Limited'), 0)
    AS limited_contracts,
  CAST(ROUND(TRY_DIVIDE(
    SUM(contracts) FILTER (WHERE procurement_method <> 'Not published'),
    SUM(contracts)
  ), 4) AS DECIMAL(5, 4)) AS method_published_share,
  CAST(ROUND(TRY_DIVIDE(
    COALESCE(SUM(contracts) FILTER (WHERE procurement_method = 'Limited'), 0),
    SUM(contracts) FILTER (WHERE procurement_method <> 'Not published')
  ), 4) AS DECIMAL(5, 4)) AS limited_share_of_contracts,
  CAST(ROUND(TRY_DIVIDE(
    COALESCE(SUM(gross_value) FILTER (WHERE procurement_method = 'Limited'), 0),
    SUM(gross_value) FILTER (WHERE procurement_method <> 'Not published')
  ), 4) AS DECIMAL(5, 4)) AS limited_share_of_value
FROM workspace.gold.procurement_method_mix
GROUP BY department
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
