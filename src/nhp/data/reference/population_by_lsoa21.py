import logging
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nhp.data.get_spark import get_spark
from nhp.data.reference.lsoa_lookups import get_lsoa21_to_lad23
from nhp.data.reference.population_estimates import PopulationEstimates
from nhp.data.table_names import table_names


def create_pop_by_lsoa21(spark: SparkSession, table: str) -> None:
    population_estimates = PopulationEstimates()

    spark.sql(f"DROP TABLE IF EXISTS {table}")

    for year, file_title in population_estimates.year_to_file.items():
        df = population_estimates.process_year(year, file_title)
        df = spark.createDataFrame(df).repartition(1)

        df.write.mode("append").saveAsTable(table)


def get_pop_by_lsoa21(spark: SparkSession, overwrite: bool = False) -> DataFrame:
    table = table_names.reference_pop_by_lsoa21
    if not spark.catalog.tableExists(table) or overwrite:
        create_pop_by_lsoa21(spark, table)

    return spark.read.table(table)


def create_pop_by_lad23(spark: SparkSession) -> DataFrame:
    lsoa21_to_lad23 = get_lsoa21_to_lad23(spark)
    pop_by_lsoa21 = get_pop_by_lsoa21(spark)

    return (
        pop_by_lsoa21.filter(F.col("lsoa21cd").startswith("E"))
        .join(lsoa21_to_lad23, "lsoa21cd")
        .groupBy("fyear", "lad23cd", "age", "sex")
        .agg(F.sum("population").alias("population"))
    )


def get_pop_by_lad23(spark: SparkSession, overwrite: bool = False) -> DataFrame:
    table = table_names.reference_pop_by_lad23
    if not spark.catalog.tableExists(table) or overwrite:
        df = create_pop_by_lad23(spark)
        df.write.mode("overwrite").saveAsTable(table)

    return spark.read.table(table)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stderr)],
    )

    spark = get_spark()

    get_pop_by_lsoa21(spark)
    get_pop_by_lad23(spark)
