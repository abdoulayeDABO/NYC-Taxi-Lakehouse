# Construit la dimension type de paiement (gold) a partir des codes du dictionnaire TLC
# et ecrit le resultat en Parquet dans gold/dim_payment_type/.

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

dim_payment_type = spark.createDataFrame(
    [
        (-1, "Not provided"),
        (0, "Flex Fare"),
        (1, "Credit card"),
        (2, "Cash"),
        (3, "No charge"),
        (4, "Dispute"),
        (5, "Unknown"),
        (6, "Voided trip"),
    ],
    ["payment_type_id", "payment_type_name"],
)

dim_payment_type.coalesce(1).write.mode("overwrite").parquet(
    f"{BUCKET}/gold/dim_payment_type/"
)

job.commit()