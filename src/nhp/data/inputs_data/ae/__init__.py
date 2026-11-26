"""A&E Data"""

import logging
from functools import cache, reduce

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


@cache
def get_ae_tpmas(spark: SparkSession) -> DataFrame:
    """Get A&E TPMAs DataFrame

    :param spark: The spark session to use
    :type spark: SparkSession
    :return: The A&E TPMAs data
    :rtype: DataFrame
    """

    df = get_ae_df(spark)

    def _create_tpma(col: str, name: str) -> DataFrame:
        return (
            df.withColumn("strategy", F.concat(F.lit(f"{name}_"), F.col("type")))
            .withColumn("type", F.lit("activity_avoidance"))
            .withColumn("n", F.col(col).cast("int") * F.col("arrival"))
            .withColumn("d", F.col("arrival"))
        )

    ae_strategies = [
        _create_tpma(*i)
        for i in [
            ("is_frequent_attender", "frequent_attenders"),
            ("is_left_before_treatment", "left_before_seen"),
            ("is_low_cost_referred_or_discharged", "low_cost_discharged"),
            ("is_discharged_no_treatment", "discharged_no_treatment"),
        ]
    ]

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
        reduce(DataFrame.unionByName, ae_strategies)
        .withColumn("tpma_code", F.element_at(tpma_code_lookup_map, F.col("strategy")))
        .filter(F.col("tpma_code").isNotNull())
        .persist()
    )


_AE_AGE_SEX_DF_CACHE = {}


def get_ae_age_sex_data(spark: SparkSession, geography_column: str) -> DataFrame:
    """Get the ae age sex table

    :param spark: The spark session to use
    :type spark: SparkSession
    :param geography_column: The geography column to use
    :type geography_column: str
    :return: The inpatients age/sex data
    :rtype: DataFrame
    """
    if geography_column in _AE_AGE_SEX_DF_CACHE:
        logger.info("Using cached AE age sex data for %s", geography_column)
        return _AE_AGE_SEX_DF_CACHE[geography_column]

    logger.info("Creating AE age sex data for %s", geography_column)

    _AE_AGE_SEX_DF_CACHE[geography_column] = df = (
        get_ae_tpmas(spark)
        .fillna("unknown", [geography_column])
        .groupBy(
            "fyear", "age", "sex", geography_column, "type", "tpma_code", "strategy"
        )
        .agg(F.sum("n").alias("n"), F.sum("d").alias("d"))
        .persist()
    )

    df.count()  # materialise the cache
    logger.info("Materialised AE age sex data for %s", geography_column)

    return df
