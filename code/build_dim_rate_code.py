# Construit la dimension code tarif (gold) a partir des codes du dictionnaire TLC
# et ecrit le resultat en Parquet dans gold/dim_rate_code/.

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

dim_rate_code = spark.createDataFrame(
    [
        (-1, "Not provided"),
        (1, "Standard rate"),
        (2, "JFK"),
        (3, "Newark"),
        (4, "Nassau or Westchester"),
        (5, "Negotiated fare"),
        (6, "Group ride"),
        (99, "Unknown"),
    ],
    ["rate_code_id", "rate_code_name"],
)

dim_rate_code.coalesce(1).write.mode("overwrite").parquet(
    f"{BUCKET}/gold/dim_rate_code/"
)

job.commit()