# Construit la table de faits (silver -> gold) pour un mois : selectionne les cles vers les dimensions
# et les mesures, remplace les cles manquantes par -1, et ecrit en Parquet dans gold/fact_trips/year=YYYY/month=MM/.
# passenger_count vient de passenger_count_clean (NULL si absent ou hors 1-6), avec son indicateur de qualite.
# Parametres du job : --YEAR (ex: 2025) et --MONTH (1 a 12).

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

BUCKET = "s3://mon-projet-nyc-taxi-lakehouse"

args = getResolvedOptions(sys.argv, ["JOB_NAME", "YEAR", "MONTH"])

year = int(args["YEAR"])
month = int(args["MONTH"])

if not 1 <= month <= 12:
    raise ValueError(f"MONTH invalide : {month}")

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

silver = spark.read.parquet(f"{BUCKET}/silver/trips/year={year}/month={month:02d}/")

fact_trips = (
    silver.select(
        F.date_format("pickup_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("pickup_hour").cast("int"),
        F.col("pu_location_id").cast("int"),
        F.col("do_location_id").cast("int"),
        F.col("payment_type_id").cast("int"),
        F.col("rate_code_id").cast("int"),
        F.col("vendor_id").cast("int"),
        F.col("passenger_count_clean").cast("int").alias("passenger_count"),
        F.col("passenger_count_quality").cast("string"),
        F.col("trip_distance").cast("double"),
        F.col("trip_duration_min").cast("double"),
        F.col("fare_amount").cast("double"),
        F.col("tip_amount").cast("double"),
        F.col("tolls_amount").cast("double"),
        F.col("total_amount").cast("double"),
    )
    .fillna(
        {
            "pu_location_id": -1,
            "do_location_id": -1,
            "payment_type_id": -1,
            "rate_code_id": -1,
            "vendor_id": -1,
        }
    )
)

fact_trips.write.mode("overwrite").parquet(
    f"{BUCKET}/gold/fact_trips/year={year}/month={month:02d}/"
)

job.commit()