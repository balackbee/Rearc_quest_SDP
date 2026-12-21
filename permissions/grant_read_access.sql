-- =====================================================================================
-- Read-only access for an analyst or evaluator.
-- Run as the catalog owner (you), in a SQL editor or notebook.
-- Replace evaluator@example.com with the user's email or a group name, e.g. `analysts`.
-- =====================================================================================

-- 1) Minimum: query the Gold answers, nothing else
GRANT USE CATALOG ON CATALOG sdp_dev_catalog      TO `evaluator@example.com`;
GRANT USE SCHEMA  ON SCHEMA  sdp_dev_catalog.gold TO `evaluator@example.com`;
GRANT SELECT      ON SCHEMA  sdp_dev_catalog.gold TO `evaluator@example.com`;

-- 2) Optional: also inspect Silver, Bronze and the raw landed files
-- GRANT USE SCHEMA, SELECT ON SCHEMA sdp_dev_catalog.silver TO `evaluator@example.com`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA sdp_dev_catalog.bronze TO `evaluator@example.com`;
-- GRANT READ VOLUME ON VOLUME sdp_dev_catalog.bronze.landing_area TO `evaluator@example.com`;

-- 3) Check what was granted
SHOW GRANTS ON SCHEMA sdp_dev_catalog.gold;
