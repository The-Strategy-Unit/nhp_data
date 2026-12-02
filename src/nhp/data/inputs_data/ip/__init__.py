"""Inpatients Data"""

import logging

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from nhp.data.inputs_data.helpers import inputs_age_group
from nhp.data.table_names import table_names

logger = logging.getLogger(__name__)


def get_ip_df(spark: SparkSession) -> DataFrame:
    """Get Inpatients DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The inpatients data
    :rtype: DataFrame
    """
    return (
        spark.read.table(table_names.raw_data_apc)
        .filter(F.col("fyear") >= 201516)
        .filter(F.isnotnull("age"))
        .drop("age_group")
        .join(inputs_age_group(spark), "age")
    )


def _get_ip_tpmas(spark: SparkSession) -> DataFrame:
    """Get Inpatients TPMAs DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The inpatients TPMAs data
    :rtype: DataFrame
    """

    # general los needs to be union'd into the tpmas as we do not create the row in the  tpmas table
    # - they are generated at model runtime. but for inputs, we need to create them here
    general_los_df = (
        get_ip_df(spark)
        # only include electives and emergencies (not all non-elective)
        .filter(F.col("admimeth").rlike("^[12]"))
        # only include ordinary admissions, ignore daycases etc.
        .filter(F.col("classpat") == "1")
        .select(
            F.col("fyear"),
            F.col("provider"),
            F.col("epikey"),
            F.lit("efficiency").alias("type"),
            F.when(F.col("group") == "elective", "IP-EF-020")
            .otherwise("IP-EF-021")
            .alias("tpma_code"),
            F.concat(
                F.lit("general_los_reduction_"),
                F.when(F.col("group") == "elective", "elective").otherwise("emergency"),
            ).alias("strategy"),
            F.lit(1.0).alias("sample_rate"),
        )
    )

    tpmas_df = spark.read.table(table_names.raw_data_apc_tpmas)

    return DataFrame.unionByName(tpmas_df, general_los_df)


def get_ip_tpmas(spark: SparkSession) -> DataFrame:
    TMP_TABLE_NAME = "ip_tpmas"

    if not spark.catalog.tableExists(f"global_temp.{TMP_TABLE_NAME}"):
        logger.info("Creating IP tpma table cache")

        df = _get_ip_tpmas(spark)
        df.createOrReplaceGlobalTempView(TMP_TABLE_NAME)
        df.count()  # trigger the table to be materialised

        logger.info("Created IP tpma table cache")

    logger.info("Using IP tpma table cache")
    return spark.table(f"global_temp.{TMP_TABLE_NAME}")


def get_ip_age_sex_data(spark: SparkSession, geography_column: str) -> DataFrame:
    """Get the IP age sex table

    :param spark: The spark session to use
    :type spark: SparkSession
    :param geography_column: The geography column to use
    :type geography_column: str
    :return: The inpatients age/sex data
    :rtype: DataFrame
    """
    TMP_TABLE_NAME = f"ip_{geography_column}_age_sex"

    if not spark.catalog.tableExists(f"global_temp.{TMP_TABLE_NAME}"):
        logger.info("Creating IP age sex table cache")

        df = (
            get_ip_df(spark)
            .fillna("unknown", [geography_column])
            .join(
                get_ip_tpmas(spark),
                [
                    "fyear",
                    "provider",  # join on "provider" column, not geography_column
                    "epikey",
                ],
                "inner",
            )
            .groupBy(
                "fyear", "age", "sex", geography_column, "type", "tpma_code", "strategy"
            )
            .agg(F.sum("sample_rate").alias("n"), F.sum("speldur").alias("speldur"))
            .persist()
        )

        df.createOrReplaceGlobalTempView(TMP_TABLE_NAME)

        df.count()  # trigger the table to be materialised

        logger.info("Created IP age sex table cache")

    logger.info("Using IP age sex table cache")
    return spark.table(f"global_temp.{TMP_TABLE_NAME}")
