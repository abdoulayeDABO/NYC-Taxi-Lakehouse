# Controle complet apres gold (12 mois + total annuel) en une seule lecture S3.
# Parametre du job : --YEAR. Le job echoue si un mois ou le total annuel presente un ecart.

import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

BUCKET = "s3://mon-projet-nyc-taxi-lakehouse"

args = getResolvedOptions(sys.argv, ["JOB_NAME", "YEAR"])
year = int(args["YEAR"])
max_month = 12

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

path = f"year={year}/"
bronze_df = spark.read.parquet(f"{BUCKET}/bronze/yellow_trip/{path}")
silver_df = spark.read.parquet(f"{BUCKET}/silver/trips/{path}")
gold_df = spark.read.parquet(f"{BUCKET}/gold/fact_trips/{path}")

bronze_by_month = {int(row["month"]): row["count"] for row in bronze_df.groupBy("month").count().collect()}
silver_by_month = {int(row["month"]): row["count"] for row in silver_df.groupBy("month").count().collect()}
gold_by_month = {int(row["month"]): row["count"] for row in gold_df.groupBy("month").count().collect()}

erreurs = []
total_bronze = 0
total_silver = 0
total_gold = 0

print(f"CONTROLE VOLUME {year} (BRONZE vs SILVER vs GOLD)")
print("=" * 80)

for month in range(1, max_month + 1):
    b_count = bronze_by_month.get(month, 0)
    s_count = silver_by_month.get(month, 0)
    g_count = gold_by_month.get(month, 0)
    ecart = s_count - g_count

    total_bronze += b_count
    total_silver += s_count
    total_gold += g_count

    statut = "OK" if ecart == 0 and s_count > 0 else "KO"
    print(f"[{year}-{month:02d}] Bronze : {b_count:>10,} | Silver : {s_count:>10,} | Gold : {g_count:>10,} | Ecart S-G : {ecart:>8,} [{statut}]")

    if ecart != 0 or s_count == 0:
        erreurs.append(f"{year}-{month:02d} (ecart: {ecart:,})")

ecart_total = total_silver - total_gold
print("=" * 80)
print(f"TOTAL {year}  Bronze : {total_bronze:>10,} | Silver : {total_silver:>10,} | Gold : {total_gold:>10,} | Ecart S-G : {ecart_total:>8,}")
print("=" * 80)

if erreurs:
    raise ValueError(f"Ecarts ou mois vides detectes : {', '.join(erreurs)}")

print(f"Quality check gold OK pour {year} (mois 1 a {max_month})")
job.commit()