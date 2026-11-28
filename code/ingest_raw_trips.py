# Ingest un mois de donnees NYC Yellow Taxi (parquet) depuis l'URL source vers la zone bronze du lakehouse S3.
# Parametres du job : --YEAR (ex: 2025) et --MONTH (1 a 12).

import sys
import urllib.request

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
BUCKET = "mon-projet-nyc-taxi-lakehouse"
BRONZE_PREFIX = "bronze/yellow_trip"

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

file_name = f"yellow_tripdata_{year}-{month:02d}.parquet"
url = f"{BASE_URL}/{file_name}"
key = f"{BRONZE_PREFIX}/year={year}/month={month:02d}/{file_name}"

s3 = boto3.client("s3")

request = urllib.request.Request(
    url,
    headers={"User-Agent": "Mozilla/5.0"},
)

with urllib.request.urlopen(request, timeout=120) as response:
    s3.upload_fileobj(response, BUCKET, key)

job.commit()