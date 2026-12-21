

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.active()

CATALOG = spark.conf.get("catalog", "sdp_dev_catalog")
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

TARGET_SERIES = "PRS30006032"
TARGET_PERIOD = "Q01"


# -------------------------------------------------------------------------------------
# Q1. Mean and standard deviation of annual US population, 2013-2018 inclusive
# -------------------------------------------------------------------------------------
@dp.temporary_view(name="py_gold_population_stats")
def py_gold_population_stats() -> DataFrame:
    population = spark.read.table(f"{SILVER}.silver_population")
    return (
        population.where(F.col("year").between(2013, 2018))
        .agg(
            F.min("year").alias("first_year"),
            F.max("year").alias("last_year"),
            F.count("*").alias("years_included"),
            F.avg("population").alias("mean_population"),
            F.stddev_samp("population").alias("stddev_population_sample"),
            F.stddev_pop("population").alias("stddev_population_pop"),
        )
    )


# -------------------------------------------------------------------------------------
# Q2. Best year per series (largest summed value across quarters), with label
# -------------------------------------------------------------------------------------
@dp.temporary_view(name="py_gold_series_best_year")
def py_gold_series_best_year() -> DataFrame:
    observations = spark.read.table(f"{SILVER}.silver_bls_observations")
    series = spark.read.table(f"{SILVER}.silver_bls_series")

    # A series is 'quarterly' if it has at least one Q01-Q04 row, otherwise 'annual_only'.
    basis = observations.groupBy("series_id").agg(
        F.when(F.max(F.when(F.col("is_annual"), 0).otherwise(1)) == 1, "quarterly")
         .otherwise("annual_only")
         .alias("basis")
    )

    yearly_totals = (
        observations.join(basis, "series_id")
        .where(
            ((F.col("basis") == "quarterly") & ~F.col("is_annual"))
            | ((F.col("basis") == "annual_only") & F.col("is_annual"))
        )
        .groupBy("series_id", "basis", "year")
        .agg(
            F.sum("value").alias("total_value"),
            F.count("*").alias("periods_summed"),
        )
    )

    best_first = Window.partitionBy("series_id").orderBy(F.desc("total_value"), F.asc("year"))

    return (
        yearly_totals.withColumn("rn", F.row_number().over(best_first))
        .where(F.col("rn") == 1)
        .join(series.select("series_id", "series_title"), "series_id", "left")
        .select(
            "series_id",
            F.col("series_title").alias("series_label"),
            F.col("year").alias("best_year"),
            F.col("total_value").alias("best_year_total_value"),
            "periods_summed",
            "basis",
        )
    )


# -------------------------------------------------------------------------------------
# Q3. PRS30006032 Q01 value per year, joined with population where available
# -------------------------------------------------------------------------------------
@dp.temporary_view(name="py_gold_prs30006032_q01_population")
def py_gold_prs30006032_q01_population() -> DataFrame:
    observations = spark.read.table(f"{SILVER}.silver_bls_observations")
    population = spark.read.table(f"{SILVER}.silver_population")
    series = spark.read.table(f"{SILVER}.silver_bls_series")

    return (
        observations.where(
            (F.col("series_id") == TARGET_SERIES) & (F.col("period") == TARGET_PERIOD)
        )
        .join(population.select("year", "population"), "year", "left")
        .join(series.select("series_id", "series_title"), "series_id", "left")
        .select(
            "series_id",
            F.col("series_title").alias("series_label"),
            "year",
            "period",
            "value",
            "population",
        )
    )


# -------------------------------------------------------------------------------------
# QA: SQL (primary) vs PySpark (alternative) must agree exactly
# -------------------------------------------------------------------------------------
def compare(check_name: str, sql_df: DataFrame, py_df: DataFrame) -> DataFrame:
    """One summary row: row counts on each side and rows present on only one side."""
    py_df = py_df.select(*sql_df.columns)  # same column order on both sides
    only_one_side = sql_df.exceptAll(py_df).unionByName(py_df.exceptAll(sql_df))
    return (
        sql_df.agg(F.count("*").alias("sql_rows"))
        .crossJoin(py_df.agg(F.count("*").alias("pyspark_rows")))
        .crossJoin(only_one_side.agg(F.count("*").alias("mismatched_rows")))
        .select(F.lit(check_name).alias("check_name"), "sql_rows", "pyspark_rows", "mismatched_rows")
    )


def rounded_stats(df: DataFrame) -> DataFrame:
    """Floating-point aggregates are compared at 6 decimal places."""
    return df.select(
        "first_year", "last_year", "years_included",
        *[F.round(c, 6).alias(c) for c in
          ["mean_population", "stddev_population_sample", "stddev_population_pop"]],
    )


@dp.materialized_view(
    name=f"{GOLD}.qa_sql_vs_pyspark",
    comment="Proof that the Spark SQL (primary) and PySpark (alternative) Gold logic return identical results.",
)
@dp.expect_or_fail("sql_and_pyspark_agree", "mismatched_rows = 0 AND sql_rows = pyspark_rows")
def qa_sql_vs_pyspark() -> DataFrame:
    q1 = compare(
        "Q1 population stats",
        rounded_stats(spark.read.table(f"{GOLD}.gold_population_stats")),
        rounded_stats(spark.read.table("py_gold_population_stats")),
    )
    q2 = compare(
        "Q2 series best year",
        spark.read.table(f"{GOLD}.gold_series_best_year"),
        spark.read.table("py_gold_series_best_year"),
    )
    q3 = compare(
        "Q3 PRS30006032 Q01 with population",
        spark.read.table(f"{GOLD}.gold_prs30006032_q01_population"),
        spark.read.table("py_gold_prs30006032_q01_population"),
    )
    return q1.unionByName(q2).unionByName(q3)
