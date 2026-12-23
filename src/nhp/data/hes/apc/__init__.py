from functools import reduce

import pyspark.sql.functions as F

from nhp.data.table_names import table_names


def get_hes_apc(spark):
    df = spark.read.table(table_names.source_apc)
    # only keep finished episodes - don't use FCE, this will be 0 for classpat 3/4
    df = df.filter(F.col("EPISTAT") == 3)
    # all columns to lower case
    df = df.select([F.col(c).alias(c.lower()) for c in df.columns])
    # remove the _derived suffix
    df = reduce(
        lambda x, col: x.withColumnRenamed(col, col[:-8]),
        [i for i in df.columns if i.lower().endswith("derived")],
        df,
    )
    # recreate fyear - some rows don't have fyear (earlier than 2013)
    df = df.withColumn("fyear", F.col("period").substr(3, 4).cast("int"))
    # filter to only include from 2007
    df = df.filter(F.col("fyear") >= 2007)
    # convert fyear
    df = df.withColumn("fyear", F.col("fyear") * 100 + (F.col("fyear") + 1) % 100)
    # rename patient identifier
    df = df.withColumnRenamed("der_pseudo_nhs_number", "person_id_deid")

    return df
