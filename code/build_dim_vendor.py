# Construit la dimension fournisseur (gold) a partir des codes du dictionnaire TLC
# et ecrit le resultat en Parquet dans gold/dim_vendor/.

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

BUCKET = "s3://mon-projet-nyc-taxi-lakehouse"

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

dim_vendor = spark.createDataFrame(
    [
        (-1, "Unknown"),
        (1, "Creative Mobile Technologies"),
        (2, "Curb Mobility"),
        (6, "Myle Technologies"),
        (7, "Helix"),
    ],
    ["vendor_id", "vendor_name"],
)

dim_vendor.coalesce(1).write.mode("overwrite").parquet(f"{BUCKET}/gold/dim_vendor/")

job.commit()