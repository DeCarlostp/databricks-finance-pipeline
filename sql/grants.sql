-- Role design for the pipeline's Unity Catalog objects, as SQL.
--
-- NOT run by any notebook. Free Edition has a single user, so the two groups
-- below may not exist there, and a GRANT to a missing group fails. This file
-- records the intended design; run it in a workspace that has the groups.
--
-- Catalog: workspace (the Free Edition default). Change it here if the
-- pipeline runs in another catalog.
--
-- Two groups:
--   engineers  build and fix the pipeline: read and write bronze and silver,
--              read gold.
--   analysts   build reports: read gold only.
--
-- Bronze and silver hold supplier names and ABNs, and some suppliers may be
-- sole traders, so a row there can describe a person. Gold has no supplier
-- names or ABNs, only counts and totals. That is why analysts stop at gold.
--
-- Not granted to anyone: the tables are owned by whoever runs the job (P1-E
-- will make that one identity). The owner already has every privilege, and
-- writing gold is the job's work, not a person's.


-- engineers ------------------------------------------------------------------

-- Needed to reach any schema in the catalog. Gives no access to data by itself.
GRANT USE CATALOG ON CATALOG workspace TO `engineers`;

-- Bronze: read the raw rows and load new files. Granted on the schema so a
-- table for a new department layout is covered without another grant.
-- MODIFY also allows DELETE and UPDATE. Bronze is append only by rule: the
-- loader only ever appends, and nobody should change a bronze row by hand.
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA workspace.bronze TO `engineers`;

-- The landing volume holds the raw CSVs. Engineers upload files there for the
-- bronze notebook to load, so they need to read and write it.
GRANT READ VOLUME, WRITE VOLUME ON VOLUME workspace.bronze.landing TO `engineers`;

-- Silver: read contracts and quarantine to check rules and fix sources, and
-- rebuild the tables when a rule changes.
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA workspace.silver TO `engineers`;

-- Gold: read only. Gold is always rebuilt from silver by the job, so a hand
-- edit would be overwritten and would break the reconciliation in 03_gold.
GRANT USE SCHEMA, SELECT ON SCHEMA workspace.gold TO `engineers`;


-- analysts -------------------------------------------------------------------

-- Needed to reach the gold schema.
GRANT USE CATALOG ON CATALOG workspace TO `analysts`;

-- Gold: read only, for reports and the dashboard.
GRANT USE SCHEMA, SELECT ON SCHEMA workspace.gold TO `analysts`;

-- Nothing on bronze or silver. Without USE SCHEMA there, analysts can't see
-- those tables at all, which keeps supplier names and ABNs of possible sole
-- traders out of reach. Nothing to grant, so there is no statement here.


-- Check what was granted ------------------------------------------------------
-- SHOW GRANTS ON SCHEMA workspace.bronze;
-- SHOW GRANTS ON SCHEMA workspace.silver;
-- SHOW GRANTS ON SCHEMA workspace.gold;
-- SHOW GRANTS `analysts` ON SCHEMA workspace.silver;   -- should list nothing
