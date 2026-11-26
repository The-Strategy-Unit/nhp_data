"""Outpatients Data"""

import logging
from functools import cache, reduce

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from nhp.data.inputs_data.helpers import inputs_age_group
from nhp.data.table_names import table_names

logger = logging.getLogger(__name__)


def get_op_df(spark: SparkSession) -> DataFrame:
    """Get Outpatients DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The outpatients data
    :rtype: DataFrame
    """
    return (
        spark.read.table(table_names.raw_data_opa)
        .filter(F.col("fyear") >= 201516)
        .filter(F.isnotnull("age"))
        .drop("age_group")
        .join(inputs_age_group(spark), "age")
    )


@cache
def get_op_tpmas(spark: SparkSession) -> DataFrame:
    """Get Outpatients TPMAs DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The outpatients TPMAs data
    :rtype: DataFrame
    """
    # get the op data, but immediately remove any maternity rows. they aren't intended to be used
    # for these tpmas
    df = get_op_df(spark).filter(F.col("group") != "maternity")

    op_strategies = [
        # Follow-up reduction
        df.filter(~F.col("has_procedures"))
        .withColumn("strategy", F.concat(F.lit("followup_reduction_"), F.col("type")))
        .withColumn("type", F.lit("activity_avoidance"))
        .withColumn("n", (1 - F.col("is_first").cast("int")) * F.col("attendance"))
        .withColumn("d", F.col("attendance")),
        # Consultant to Consultant reduction
        df.withColumn(
            "strategy",
            F.concat(F.lit("consultant_to_consultant_reduction_"), F.col("type")),
        )
        .withColumn("type", F.lit("activity_avoidance"))
        .withColumn("n", F.col("is_cons_cons_ref").cast("int") * F.col("attendance"))
        .withColumn("d", F.col("attendance")),
        # GP Referred First Attendance reduction
        df.withColumn(
            "strategy",
            F.concat(F.lit("gp_referred_first_attendance_reduction_"), F.col("type")),
        )
        .withColumn("type", F.lit("activity_avoidance"))
        .withColumn(
            "n",
            (F.col("is_gp_ref") & F.col("is_first")).cast("int") * F.col("attendance"),
        )
        .withColumn("d", F.col("attendance")),
        # Convert to tele
        df.filter(~F.col("has_procedures"))
        .withColumn("strategy", F.concat(F.lit("convert_to_tele_"), F.col("type")))
        .withColumn("type", F.lit("efficiency"))
        .withColumn("n", F.col("attendance"))
        .withColumn("d", F.col("attendance") + F.col("tele_attendance")),
    ]

    tpma_code_lookup = {
        "consultant_to_consultant_reduction_adult_non-surgical": "OP-AA-001",
        "consultant_to_consultant_reduction_adult_surgical": "OP-AA-002",
        "consultant_to_consultant_reduction_child_non-surgical": "OP-AA-003",
        "consultant_to_consultant_reduction_child_surgical": "OP-AA-004",
        "followup_reduction_adult_non-surgical": "OP-AA-005",
        "followup_reduction_adult_surgical": "OP-AA-006",
        "followup_reduction_child_non-surgical": "OP-AA-007",
        "followup_reduction_child_surgical": "OP-AA-008",
        "gp_referred_first_attendance_reduction_adult_non-surgical": "OP-AA-009",
        "gp_referred_first_attendance_reduction_adult_surgical": "OP-AA-010",
        "gp_referred_first_attendance_reduction_child_non-surgical": "OP-AA-011",
        "gp_referred_first_attendance_reduction_child_surgical": "OP-AA-012",
        "convert_to_tele_adult_non-surgical": "OP-EF-001",
        "convert_to_tele_adult_surgical": "OP-EF-002",
        "convert_to_tele_child_non-surgical": "OP-EF-003",
        "convert_to_tele_child_surgical": "OP-EF-004",
    }
    tpma_code_lookup_map = F.create_map(
        *[x for k, v in tpma_code_lookup.items() for x in (F.lit(k), F.lit(v))]
    )

    return (
        reduce(DataFrame.unionByName, op_strategies)
        .withColumn("tpma_code", F.element_at(tpma_code_lookup_map, F.col("strategy")))
        .filter(F.col("tpma_code").isNotNull())
        .persist()
    )


_OP_AGE_SEX_DF_CACHE = {}


def get_op_age_sex_data(spark: SparkSession, geography_column: str) -> DataFrame:
    """Get the op age sex table

    :param spark: The spark session to use
    :type spark: SparkSession
    :param geography_column: The geography column to use
    :type geography_column: str
    :return: The outpatients age/sex data
    :rtype: DataFrame
    """
    if geography_column in _OP_AGE_SEX_DF_CACHE:
        logger.info("Using cached OP age sex data for %s", geography_column)
        return _OP_AGE_SEX_DF_CACHE[geography_column]

    logger.info("Creating OP age sex data for %s", geography_column)

    _OP_AGE_SEX_DF_CACHE[geography_column] = df = (
        get_op_tpmas(spark)
        .fillna("unknown", [geography_column])
        .groupBy(
            "fyear", "age", "sex", geography_column, "type", "tpma_code", "strategy"
        )
        .agg(F.sum("n").alias("n"), F.sum("d").alias("d"))
        .persist()
    )
    df.count()  # materialise the cache
    logger.info("Materialised OP age sex data for %s", geography_column)

    return df
