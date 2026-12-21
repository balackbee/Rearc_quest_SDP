
-- Q1. Mean and standard deviation of the annual US population, 2013-2018 inclusive.

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.gold_population_stats (
  CONSTRAINT all_six_years_present EXPECT (years_included = 6)
)
COMMENT 'Q1: Mean and standard deviation of annual US population for 2013-2018 inclusive.'
AS SELECT
  MIN(year)                AS first_year,
  MAX(year)                AS last_year,
  COUNT(*)                 AS years_included,
  AVG(population)          AS mean_population,
  STDDEV_SAMP(population)  AS stddev_population_sample,
  STDDEV_POP(population)   AS stddev_population_pop
FROM ${catalog}.silver.silver_population
WHERE year BETWEEN 2013 AND 2018;


-- Q2. For every series_id, the year with the largest sum of value across its quarters.

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.gold_series_best_year (
  CONSTRAINT has_readable_label EXPECT (series_label IS NOT NULL),
  CONSTRAINT has_best_year      EXPECT (best_year IS NOT NULL)
)
COMMENT 'Q2: Best year (largest summed value across quarters) for every BLS series, with a readable label.'
AS
WITH series_basis AS (
  SELECT
    series_id,
    CASE WHEN MAX(CASE WHEN is_annual THEN 0 ELSE 1 END) = 1
         THEN 'quarterly'
         ELSE 'annual_only' END AS basis
  FROM ${catalog}.silver.silver_bls_observations
  GROUP BY series_id
),
yearly_totals AS (
  SELECT
    o.series_id,
    b.basis,
    o.year,
    SUM(o.value) AS total_value,
    COUNT(*)     AS periods_summed
  FROM ${catalog}.silver.silver_bls_observations o
  JOIN series_basis b
    ON o.series_id = b.series_id
  WHERE (b.basis = 'quarterly'   AND NOT o.is_annual)
     OR (b.basis = 'annual_only' AND o.is_annual)
  GROUP BY o.series_id, b.basis, o.year
),
ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY total_value DESC, year ASC) AS rn
  FROM yearly_totals
)
SELECT
  r.series_id,
  s.series_title   AS series_label,
  r.year           AS best_year,
  r.total_value    AS best_year_total_value,
  r.periods_summed,
  r.basis
FROM ranked r
LEFT JOIN ${catalog}.silver.silver_bls_series s
  ON r.series_id = s.series_id
WHERE r.rn = 1;


-- Q3. series_id = PRS30006032, period = Q01: value per year with that year's
--     population where available. LEFT JOIN keeps years without population (NULL).

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.gold_prs30006032_q01_population (
  CONSTRAINT has_value EXPECT (value IS NOT NULL)
)
COMMENT 'Q3: PRS30006032 Q01 value per year, joined with US population for that year where available.'
AS SELECT
  o.series_id,
  s.series_title AS series_label,
  o.year,
  o.period,
  o.value,
  p.population
FROM ${catalog}.silver.silver_bls_observations o
LEFT JOIN ${catalog}.silver.silver_population p
  ON o.year = p.year
LEFT JOIN ${catalog}.silver.silver_bls_series s
  ON o.series_id = s.series_id
WHERE o.series_id = 'PRS30006032'
  AND o.period    = 'Q01';
