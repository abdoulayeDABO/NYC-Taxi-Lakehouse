# Transforme un mois de trips (bronze -> silver) : lecture directe du parquet brut, cast des types, nettoyage,
# colonnes calculees, renommage des cles vers les dimensions, ecriture en Parquet dans silver/trips/year=YYYY/month=MM/.
# Les trajets sans nombre de passagers (NULL) sont conserves : passenger_count_clean vaut NULL hors 1-6
# et passenger_count_quality indique missing / zero / out_of_range / valid.
# Parametres du job : --YEAR (ex: 2025) et --MONTH (1 a 12).

import sys
from datetime import date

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

month_start = date(year, month, 1)
month_end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

trips = spark.read.parquet(
    f"{BUCKET}/bronze/yellow_trip/year={year}/month={month:02d}/"
)

trips = (
    trips
    .withColumn("passenger_count", F.col("passenger_count").cast("int"))
    .withColumn("trip_distance", F.col("trip_distance").cast("double"))
    .withColumn("fare_amount", F.col("fare_amount").cast("double"))
    .withColumn("tip_amount", F.col("tip_amount").cast("double"))
    .withColumn("tolls_amount", F.col("tolls_amount").cast("double"))
    .withColumn("total_amount", F.col("total_amount").cast("double"))
    .withColumn("pu_location_id", F.col("PULocationID").cast("int"))
    .withColumn("do_location_id", F.col("DOLocationID").cast("int"))
    .withColumn("payment_type_id", F.col("payment_type").cast("int"))
    .withColumn("rate_code_id", F.col("RatecodeID").cast("int"))
    .withColumn("vendor_id", F.col("VendorID").cast("int"))
    .withColumn("tpep_pickup_datetime", F.col("tpep_pickup_datetime").cast("timestamp"))
    .withColumn("tpep_dropoff_datetime", F.col("tpep_dropoff_datetime").cast("timestamp"))
    .drop("PULocationID", "DOLocationID", "payment_type", "RatecodeID", "VendorID")
)

silver = (
    trips
    .dropDuplicates()
    .dropna(subset=["tpep_pickup_datetime", "tpep_dropoff_datetime"])
    .filter(F.col("trip_distance").between(0.01, 199.99))
    .filter(F.col("fare_amount").between(0.01, 999.99))
    .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
    .filter(F.col("tpep_pickup_datetime") >= F.lit(month_start.isoformat()))
    .filter(F.col("tpep_pickup_datetime") < F.lit(month_end.isoformat()))
)

silver = (
    silver
    .withColumn(
        "passenger_count_clean",
        F.when(F.col("passenger_count").between(1, 6), F.col("passenger_count")).cast("int"),
    )
    .withColumn(
        "passenger_count_quality",
        F.when(F.col("passenger_count").isNull(), F.lit("missing"))
        .when(F.col("passenger_count") == 0, F.lit("zero"))
        .when(F.col("passenger_count") > 6, F.lit("out_of_range"))
        .otherwise(F.lit("valid")),
    )
    .withColumn(
        "trip_duration_min",
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60,
    )
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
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

silver.write.mode("overwrite").parquet(
    f"{BUCKET}/silver/trips/year={year}/month={month:02d}/"
)

job.commit()