# Ingest raw zones and load them in bronze folder

import sys
import io
import urllib.request
from datetime import datetime, UTC

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
BUCKET = "mon-projet-nyc-taxi-lakehouse"   
BRONZE_PREFIX = "bronze/taxi_zone_lookup"

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

with urllib.request.urlopen(URL, timeout=60) as response:
    raw_bytes = response.read()

ingestion_date = datetime.now(UTC).strftime("%Y-%m-%d")
key = f"{BRONZE_PREFIX}/ingestion_date={ingestion_date}/taxi_zone_lookup.csv"

s3 = boto3.client("s3")
s3.put_object(Bucket=BUCKET, Key=key, Body=raw_bytes)


job.commit()