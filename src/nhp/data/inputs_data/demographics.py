"""Demographics/Birth/Catchments"""

import logging
import os
import sys

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from nhp.data.get_spark import get_spark
from nhp.data.inputs_data.save_parquet import save_parquet
from nhp.data.table_names import table_names

logger = logging.getLogger(__name__)

DEMOGRAPHICS_MIN_YEAR, DEMOGRAPHICS_MAX_YEAR = 2023, 2047
PROJECTIONS_TO_INCLUDE = [
    "migration_category",
    "var_proj_5_year_migration",
    "var_proj_10_year_migration",
    "var_proj_high_intl_migration",
    "var_proj_low_intl_migration",
    "var_proj_zero_net_migration",
]
PROJECTION_YEAR = 2022


def _save_csv(df: DataFrame, geography_column: str, path: str) -> None:
    grouping_cols = ["fyear", geography_column, "variant"]
    gdf = df.toPandas().groupby(grouping_cols, dropna=True)

    logger.info("Saving csv files to %s", path)

    for partition_values, partition_df in gdf:
        assert isinstance(partition_values, tuple)
        fyear = int(partition_values[0])
        geography = partition_values[1]
        variant = partition_values[2]

        directory = f"{path}/{fyear}/{geography}"

        os.makedirs(directory, exist_ok=True)
        file = f"{directory}/{variant}.csv"

        partition_df.drop(columns=grouping_cols).sort_values(["sex", "age"]).to_csv(
            file, index=False
        )
        logger.info("* saved %s", file.removeprefix(path))

    logger.info("Finished saving csv files for %s", path)


def extract_provider_population(path: str, spark: SparkSession) -> None:
    """Extract Provider Population data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """

    _save_csv(
        spark.read.table(table_names.reference_population_provider_demographics),
        "provider",
        f"{path}/demographics/population",
    )


def extract_provider_birth_factors(path: str, spark: SparkSession) -> None:
    """Extract Birth Factors data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """
    _save_csv(
        spark.read.table(table_names.reference_population_provider_births),
        "provider",
        f"{path}/demographics/births",
    )


def extract_provider_catchments(path: str, spark: SparkSession) -> None:
    """Extract Provider Catchments data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """
    df = (
        spark.read.table(table_names.reference_provider_lad23_splits)
        .filter(F.col("fyear") >= 202324)
        .orderBy("fyear", "provider", "lad23cd", "sex", "age")
    )
    save_parquet(df, f"{path}/provider_catchments")


def _transform_demographics_table(df: DataFrame, geography_column: str) -> DataFrame:

    return (
        df.filter(F.col("projection_year") == PROJECTION_YEAR)
        .filter(F.col("projection").isin(PROJECTIONS_TO_INCLUDE))
        .filter(F.col("year").between(DEMOGRAPHICS_MIN_YEAR, DEMOGRAPHICS_MAX_YEAR))
        .withColumnRenamed("projection", "variant")
        .selectExpr("*", "explode(array(202324, 202425, 202526)) as fyear")
        .groupBy("fyear", "variant", geography_column, "sex", "age")
        .pivot("year")
        .agg(F.sum("value"))
    )


def extract_lad23_population(path: str, spark: SparkSession) -> None:
    """Extract LAD23 Population data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """
    la_lookup = spark.read.table(
        table_names.reference_lad22_to_lad23
    ).withColumnRenamed("lad22cd", "area_code")
    df = _transform_demographics_table(
        spark.read.table(table_names.population_projections_demographics)
        .join(la_lookup, "area_code", "inner")
        .filter(F.col("area_code").startswith("E")),
        "lad23cd",
    )

    _save_csv(df, "lad23cd", f"{path}/demographics/population")


def extract_lad23_births(path: str, spark: SparkSession) -> None:
    """Extract LAD23 Births data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """
    la_lookup = spark.read.table(
        table_names.reference_lad22_to_lad23
    ).withColumnRenamed("lad22cd", "area_code")

    df = _transform_demographics_table(
        spark.read.table(table_names.population_projections_births)
        .filter(F.col("area_code").startswith("E"))
        .join(la_lookup, "area_code", "inner")
        .withColumn("sex", F.lit("2")),
        "lad23cd",
    )

    _save_csv(df, "lad23cd", f"{path}/demographics/births")


def extract_icb_population(path: str, spark: SparkSession) -> None:
    """Extract ICB Population data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """
    icb_catchments = spark.read.table(table_names.reference_icb_catchments)
    la_lookup = spark.read.table(
        table_names.reference_lad22_to_lad23
    ).withColumnRenamed("lad22cd", "area_code")

    df = _transform_demographics_table(
        spark.read.table(table_names.population_projections_demographics)
        .join(la_lookup, "area_code", "inner")
        .join(
            icb_catchments.alias("icb"),
            on=[F.col("lad23cd") == F.col("icb.area_code")],
            how="inner",
        )
        .withColumn("value", F.col("value") * F.col("pcnt")),
        "icb",
    )

    _save_csv(df, "icb", f"{path}/demographics/population")


def extract_icb_births(path: str, spark: SparkSession) -> None:
    """Extract ICB Births data

    :param path: the path to save the extracted data
    :type path: str
    :param spark: the spark session to use
    :type spark: SparkSession
    """
    icb_catchments = spark.read.table(table_names.reference_icb_catchments)
    la_lookup = spark.read.table(
        table_names.reference_lad22_to_lad23
    ).withColumnRenamed("lad22cd", "area_code")

    df = _transform_demographics_table(
        spark.read.table(table_names.population_projections_births)
        .join(la_lookup, "area_code", "inner")
        .join(
            icb_catchments.alias("icb"),
            on=[F.col("lad23cd") == F.col("icb.area_code")],
            how="inner",
        )
        .withColumn("value", F.col("value") * F.col("pcnt"))
        .withColumn("sex", F.lit("2")),
        "icb",
    )

    _save_csv(df, "icb", f"{path}/demographics/births")


def extract_demographics(geography_column: str, spark: SparkSession) -> None:

    assert geography_column in ["provider", "lad23cd", "icb"], (
        "invalid geography_column"
    )

    path = f"{table_names.inputs_save_path}/{geography_column}"

    if geography_column == "provider":
        extract_provider_population(path, spark)
        extract_provider_birth_factors(path, spark)
        extract_provider_catchments(path, spark)
    elif geography_column == "icb":
        extract_icb_population(path, spark)
        extract_icb_births(path, spark)
    elif geography_column == "lad23cd":
        extract_lad23_population(path, spark)
        extract_lad23_births(path, spark)


def main() -> None:
    geography_column = sys.argv[1]
    spark = get_spark()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stderr)],
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)

    extract_demographics(geography_column, spark)
