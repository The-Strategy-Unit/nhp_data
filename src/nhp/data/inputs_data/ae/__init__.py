"""A&E Data"""

import logging

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from nhp.data.inputs_data.helpers import inputs_age_group
from nhp.data.table_names import table_names

logger = logging.getLogger(__name__)


def get_ae_df(spark: SparkSession) -> DataFrame:
    """Get A&E DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The outpatients data
    :rtype: DataFrame
    """
    return (
        spark.read.table(table_names.raw_data_ecds)
        .filter(F.col("fyear") >= 201516)
        .filter(F.isnotnull("age"))
        .drop("age_group")
        .join(inputs_age_group(spark), "age")
    )


def _get_ae_tpmas(spark: SparkSession) -> DataFrame:
    tpmas = [
        ("is_frequent_attender", "frequent_attenders"),
        ("is_left_before_treatment", "left_before_seen"),
        ("is_low_cost_referred_or_discharged", "low_cost_discharged"),
        ("is_discharged_no_treatment", "discharged_no_treatment"),
    ]
    stack_expr = ", ".join(f"'{name}', {col}" for col, name in tpmas)

    tpma_code_lookup = {
        "discharged_no_treatment_adult_ambulance": "AE-AA-001",
        "discharged_no_treatment_adult_walk-in": "AE-AA-002",
        "discharged_no_treatment_child_ambulance": "AE-AA-003",
        "discharged_no_treatment_child_walk-in": "AE-AA-004",
        "frequent_attenders_adult_ambulance": "AE-AA-005",
        "frequent_attenders_adult_walk-in": "AE-AA-006",
        "frequent_attenders_child_ambulance": "AE-AA-007",
        "frequent_attenders_child_walk-in": "AE-AA-008",
        "left_before_seen_adult_ambulance": "AE-AA-009",
        "left_before_seen_adult_walk-in": "AE-AA-010",
        "left_before_seen_child_ambulance": "AE-AA-011",
        "left_before_seen_child_walk-in": "AE-AA-012",
        "low_cost_discharged_adult_ambulance": "AE-AA-013",
        "low_cost_discharged_adult_walk-in": "AE-AA-014",
        "low_cost_discharged_child_ambulance": "AE-AA-015",
        "low_cost_discharged_child_walk-in": "AE-AA-016",
    }
    tpma_code_lookup_map = F.create_map(
        *[x for k, v in tpma_code_lookup.items() for x in (F.lit(k), F.lit(v))]
    )

    return (
        get_ae_df(spark)
        .selectExpr("*", f"stack({len(tpmas)}, {stack_expr}) as (strategy, n)")
        .withColumn("strategy", F.concat(F.col("strategy"), F.lit("_"), F.col("type")))
        .withColumn("type", F.lit("activity_avoidance"))
        .withColumn("n", F.col("n").cast("int") * F.col("arrival"))
        .withColumn("d", F.col("arrival"))
        .withColumn("tpma_code", F.element_at(tpma_code_lookup_map, F.col("strategy")))
        .filter(F.col("tpma_code").isNotNull())
    )


def get_ae_tpmas(spark: SparkSession) -> DataFrame:
    """Get A&E TPMAs DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The A&E TPMAs data
    :rtype: DataFrame
    """
    TMP_TABLE_NAME = "ae_tpmas"

    if not spark.catalog.tableExists(f"global_temp.{TMP_TABLE_NAME}"):
        logger.info("Creating AE age sex table cache")

        df = _get_ae_tpmas(spark)
        df.createOrReplaceGlobalTempView(TMP_TABLE_NAME)
        df.count()  # trigger the table to be materialised

        logger.info("Created AE tpma table cache")

    logger.info("Using AE tpma table cache")
    return spark.table(f"global_temp.{TMP_TABLE_NAME}")


def get_ae_age_sex_data(spark: SparkSession, geography_column: str) -> DataFrame:
    """Get the ae age sex table

    :param spark: The spark session to use
    :type spark: SparkSession
    :param geography_column: The geography column to use
    :type geography_column: str
    :return: The inpatients age/sex data
    :rtype: DataFrame
    """
    TMP_TABLE_NAME = f"ae_{geography_column}_age_sex"

    if not spark.catalog.tableExists(f"global_temp.{TMP_TABLE_NAME}"):
        logger.info("Creating AE age sex table cache")

        df = (
            get_ae_tpmas(spark)
            .fillna("unknown", [geography_column])
            .groupBy(
                "fyear", "age", "sex", geography_column, "type", "tpma_code", "strategy"
            )
            .agg(F.sum("n").alias("n"), F.sum("d").alias("d"))
            .persist()
        )

        df.createOrReplaceGlobalTempView(TMP_TABLE_NAME)

        df.count()  # trigger the table to be materialised

        logger.info("Created AE age sex table cache")

    logger.info("Using AE age sex table cache")
    return spark.table(f"global_temp.{TMP_TABLE_NAME}")
