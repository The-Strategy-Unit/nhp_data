"""Activity TPMAs for the NHP model."""

from collections import defaultdict
from enum import Enum

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from nhp.data.get_spark import get_spark
from nhp.data.raw_data.tpmas.ip.activity_avoidance import *
from nhp.data.raw_data.tpmas.ip.efficiency import *
from nhp.data.table_names import table_names

__registered_TPMAs = defaultdict(dict)


class TPMAType(Enum):
    EFFICIENCY = "efficiency"
    ACTIVITY_AVOIDANCE = "activity_avoidance"


class TPMA:
    """Activity TPMA

    A class that encapsulates the logic for extracting activity TPMAs for the NHP model.
    Each TPMA should contain two columns: epikey and sample rate.

    Sample rate should be a float in the range [0, 1].
    Most of the time this value should simply be 1.

    Should be created by decorating a function that generates a TPMA DataFrame with @TPMA.
    """

    def __init__(
        self, tpma_type: TPMAType, tpma_code: str, tpma_name: str, definition: DataFrame
    ):
        self.tpma_type = tpma_type
        self.tpma_code = tpma_code
        self.tpma_name = tpma_name
        self._definition = definition
        self.spark = get_spark()

    def get(self) -> DataFrame:
        """Get the RDD for this TPMA"""
        return self._definition

    def __repr__(self):
        return str(self)

    def __str__(self):
        return f"TPMA: {self.tpma_code} ({self.tpma_name} - {self.tpma_type})"

    def save(self) -> None:
        """Save the TPMA"""
        print(f"Saving {self!s}")

        # get the TPMAs we want to insert
        source = (
            self.get()
            .withColumn("type", F.lit(self.tpma_type.value))
            .withColumn("tpma_code", F.lit(self.tpma_code))
            .withColumn("strategy", F.lit(self.tpma_name))
        )

        # get the table to load the TPMAs to
        target = (
            DeltaTable.createIfNotExists(self.spark)
            .tableName(table_names.raw_data_apc_tpmas)
            .addColumns(source.schema)
            .partitionedBy("fyear", "provider")
            .execute()
        )
        # perform an upsert
        (
            target.alias("target")
            .merge(
                source.alias("source"),
                " and ".join(  # noqa: FLY002
                    [
                        "source.fyear = target.fyear",
                        "source.provider = target.provider",
                        "source.epikey = target.epikey",
                        "source.type = target.type",
                        "source.tpma_code = target.tpma_code",
                    ]
                ),
            )
            # update the rows that have changed
            .whenMatchedUpdateAll(condition="target.sample_rate != source.sample_rate")
            # insert the rows that previously didn't exist
            .whenNotMatchedInsertAll()
            # delete rows for this strategy that no longer exist
            .whenNotMatchedBySourceDelete(
                condition=" and ".join(
                    [
                        f"target.tpma_code = '{self.tpma_code}'",
                        f"target.type = '{self.tpma_type.value}'",
                    ]
                )
            )
            .execute()
        )


def tpma(tpma_type: TPMAType, tpma_code: str, tpma_name: str | None = None):
    """TPMA Decorator

    A decorator to use for functions that generate a TPMA DataFrame

    :param tpma_type: The type of TPMA
    :type tpma_type: TPMAType
    :param tpma_code: The TPMA code
    :type tpma_code: str
    :param tpma_name: The name of the TPMA, defaults to None
    :type tpma_name: str, optional
    """

    def decorator(func):
        nonlocal tpma_name
        if tpma_name is None:
            tpma_name = func.__name__.lstrip("_")

        m = TPMA(tpma_type, tpma_code, tpma_name, func())

        if tpma_code in __registered_TPMAs[tpma_code]:
            raise DuplicateTPMAError(f"duplicate {m!s}")

        __registered_TPMAs[tpma_type][tpma_code] = m

        def wrapper():
            return m

        return wrapper

    return decorator


def activity_avoidance_tpma(tpma_code: str, tpma_name: str | None = None):
    """Activity Avoidance TPMA Decorator"""
    return tpma(TPMAType.ACTIVITY_AVOIDANCE, tpma_code, tpma_name)


def efficiency_tpma(tpma_code: str, tpma_name: str | None = None):
    """Efficiency TPMA Decorator"""
    return tpma(TPMAType.EFFICIENCY, tpma_code, tpma_name)


class DuplicateTPMAError(Exception):
    """Duplicate TPMA Error"""
