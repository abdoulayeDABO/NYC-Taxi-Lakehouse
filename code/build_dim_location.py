# Initialise la dimension location (gold) a partir du CSV brut en bronze :
# renomme LocationID en location_id (cast en entier), nettoie les valeurs N/A,
# ajoute la ligne -1 (Not provided) et ecrit le resultat en Parquet dans gold/dim_location/.
# Parametre du job : --INGESTION_DATE (ex: 2026-11-26).

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Row
from pyspark.sql import functions as F

BUCKET = "s3://mon-projet-nyc-taxi-lakehouse"

args = getResolvedOptions(sys.argv, ["JOB_NAME", "INGESTION_DATE"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

zones = (
    spark.read
    .option("header", "true")
    .csv(f"{BUCKET}/bronze/taxi_zone_lookup/ingestion_date={args['INGESTION_DATE']}/")
)

dim_location = zones.select(
    F.col("LocationID").cast("int").alias("location_id"),
    F.when(F.col("Borough") == "N/A", "Unknown")
     .otherwise(F.coalesce(F.col("Borough"), F.lit("Unknown"))).alias("borough"),
    F.when(F.col("Zone") == "N/A", "Outside NYC")
     .otherwise(F.coalesce(F.col("Zone"), F.lit("Unknown"))).alias("zone"),
    F.when(F.col("service_zone") == "N/A", "Unknown")
     .otherwise(F.coalesce(F.col("service_zone"), F.lit("Unknown"))).alias("service_zone"),
)

not_provided = spark.createDataFrame(
    [Row(location_id=-1, borough="Not provided", zone="Not provided", service_zone="Not provided")]
)

dim_location = dim_location.unionByName(not_provided)

dim_location.coalesce(1).write.mode("overwrite").parquet(f"{BUCKET}/gold/dim_location/")

job.commit()