"""Generate Diagnoses Dataframe"""

import logging
import sys
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from nhp.data.get_spark import get_spark
from nhp.data.inputs_data.acute_providers import filter_acute_providers
from nhp.data.inputs_data.ae.diagnoses import get_ae_diagnoses
from nhp.data.inputs_data.ip.diagnoses import get_ip_diagnoses
from nhp.data.inputs_data.op.diagnoses import get_op_diagnoses
from nhp.data.inputs_data.save_parquet import save_parquet
from nhp.data.table_names import table_names


def get_diagnoses(spark: SparkSession, geography_column: str) -> DataFrame:
    """Get Diagnoses (combined)

    :param spark: The spark session to use
    :type spark: SparkSession
    :param geography_column: The geography column to use
    :type geography_column: str
    :return: The diagnoses data
    :rtype: DataFrame
    """
    fns = [get_ae_diagnoses, get_ip_diagnoses, get_op_diagnoses]

    return reduce(
        DataFrame.unionByName, [f(spark, geography_column) for f in fns]
    ).orderBy("fyear", geography_column, "tpma_code", "strategy", "rn")


def save_diagnoses(path: str, spark: SparkSession, geography_column: str) -> None:
    """Save diagnoses data.

    :param path: The path to save the data to
    :type path: str
    :param geography_column: The geography column to use
    :type geography_column: str
    :param spark: The spark session to use
    :type spark: SparkSession
    """
    df = get_diagnoses(spark, geography_column)

    if geography_column == "provider":
        df = filter_acute_providers(spark, df, "provider")
    df = df.filter(F.col(geography_column) != "unknown")

    save_parquet(df, f"{path}/diagnoses")


def main():
    geography_column = sys.argv[1]
    assert geography_column in ["provider", "lad23cd", "icb"], (
        "invalid geography_column"
    )

    path = f"{table_names.inputs_save_path}/{geography_column}"
    spark = get_spark()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stderr)],
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)

    save_diagnoses(path, spark, geography_column)
