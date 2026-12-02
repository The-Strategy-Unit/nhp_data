"""Outpatients Data"""

import logging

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


def _get_op_tpmas(spark: SparkSession) -> DataFrame:

    strategies = [
        (
            "followup_reduction",  # strategy name
            "activity_avoidance",  # tpma type
            "NOT has_procedures",  # include row condition
            "(1 - CAST(is_first AS INT)) * attendance",  # n column
            "attendance",  # d column
        ),
        (
            "consultant_to_consultant_reduction",
            "activity_avoidance",
            "TRUE",
            "CAST(is_cons_cons_ref AS INT) * attendance",
            "attendance",
        ),
        (
            "gp_referred_first_attendance_reduction",
            "activity_avoidance",
            "TRUE",
            "CAST(is_gp_ref AND is_first AS INT) * attendance",
            "attendance",
        ),
        (
            "convert_to_tele",
            "efficiency",
            "NOT has_procedures",
            "attendance",
            "attendance + tele_attendance",
        ),
    ]

    # Generate one row per strategy
    stack_expr = ", ".join(
        f"'{name}', '{type_}', {condition}, {n}, {d}"
        for name, type_, condition, n, d in strategies
    )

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
        get_op_df(spark)
        # Remove maternity rows
        .filter(F.col("group") != "maternity")
        .selectExpr(
            "*",
            f"""
        stack(
            {len(strategies)},
            {stack_expr}
        ) as (strategy_prefix, tpma_type, include_row, n, d)
        """,
        )
        .filter(F.expr("include_row"))
        .withColumn(
            "strategy", F.concat(F.col("strategy_prefix"), F.lit("_"), F.col("type"))
        )
        .withColumn("type", F.col("tpma_type"))
        .drop("strategy_prefix", "tpma_type", "include_row")
        .withColumn("tpma_code", F.element_at(tpma_code_lookup_map, F.col("strategy")))
        .filter(F.col("tpma_code").isNotNull())
    )


def get_op_tpmas(spark: SparkSession) -> DataFrame:
    TMP_TABLE_NAME = "op_tpmas"

    if not spark.catalog.tableExists(f"global_temp.{TMP_TABLE_NAME}"):
        logger.info("Creating OP tpma table cache")

        df = _get_op_tpmas(spark)
        df.createOrReplaceGlobalTempView(TMP_TABLE_NAME)
        df.count()  # trigger the table to be materialised

        logger.info("Created OP tpma table cache")

    logger.info("Using OP tpma table cache")
    return spark.table(f"global_temp.{TMP_TABLE_NAME}")


def get_op_age_sex_data(spark: SparkSession, geography_column: str) -> DataFrame:
    """Get the op age sex table

    :param spark: The spark session to use
    :type spark: SparkSession
    :param geography_column: The geography column to use
    :type geography_column: str
    :return: The outpatients age/sex data
    :rtype: DataFrame
    """
    TMP_TABLE_NAME = f"op_{geography_column}_age_sex"

    if not spark.catalog.tableExists(f"global_temp.{TMP_TABLE_NAME}"):
        logger.info("Creating OP age sex table cache")

        df = (
            get_op_tpmas(spark)
            .fillna("unknown", [geography_column])
            .groupBy(
                "fyear", "age", "sex", geography_column, "type", "tpma_code", "strategy"
            )
            .agg(F.sum("n").alias("n"), F.sum("d").alias("d"))
            .persist()
        )

        df.createOrReplaceGlobalTempView(TMP_TABLE_NAME)

        df.count()  # trigger the table to be materialised

        logger.info("Created OP age sex table cache")

    logger.info("Using OP age sex table cache")
    return spark.table(f"global_temp.{TMP_TABLE_NAME}")
