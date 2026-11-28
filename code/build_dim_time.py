# Construit la dimension date (gold) : une ligne par jour entre START_DATE et END_DATE,
# avec les attributs calendaires, et ecrit le resultat en Parquet dans gold/dim_date/.
# Parametres du job : --START_DATE (ex: 2025-01-01) et --END_DATE (ex: 2025-12-31).

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

BUCKET = "s3://mon-projet-nyc-taxi-lakehouse"

args = getResolvedOptions(sys.argv, ["JOB_NAME", "START_DATE", "END_DATE"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

dates = spark.range(1).select(
    F.explode(
        F.sequence(
            F.lit(args["START_DATE"]).cast("date"),
            F.lit(args["END_DATE"]).cast("date"),
            F.expr("interval 1 day"),
        )
    ).alias("date")
)

dim_date = dates.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    F.col("date"),
    F.year("date").alias("year"),
    F.quarter("date").alias("quarter"),
    F.month("date").alias("month"),
    F.date_format("date", "MMMM").alias("month_name"),
    F.dayofmonth("date").alias("day"),
    (((F.dayofweek("date") + 5) % 7) + 1).alias("day_of_week"),
    F.date_format("date", "EEEE").alias("day_name"),
    F.weekofyear("date").alias("week_of_year"),
    (((F.dayofweek("date") + 5) % 7) + 1 >= 6).alias("is_weekend"),
)

dim_date.coalesce(1).write.mode("overwrite").parquet(f"{BUCKET}/gold/dim_date/")

job.commit()