# # Construit la table de faits (silver -> gold) pour un mois : selectionne les cles vers les dimensions
# # et les mesures, remplace les cles manquantes par -1, et ecrit en Parquet dans gold/fact_trips/year=YYYY/month=MM/.
# # Parametres du job : --YEAR (ex: 2025) et --MONTH (1 a 12).

# import sys

# from awsglue.context import GlueContext
# from awsglue.job import Job
# from awsglue.utils import getResolvedOptions
# from pyspark.context import SparkContext
# from pyspark.sql import functions as F

# BUCKET = "s3://mon-projet-nyc-taxi-lakehouse"

# args = getResolvedOptions(sys.argv, ["JOB_NAME", "YEAR", "MONTH"])

# year = int(args["YEAR"])
# month = int(args["MONTH"])

# if not 1 <= month <= 12:
#     raise ValueError(f"MONTH invalide : {month}")

# sc = SparkContext()
# glueContext = GlueContext(sc)
# spark = glueContext.spark_session
# job = Job(glueContext)
# job.init(args["JOB_NAME"], args)

# silver = spark.read.parquet(f"{BUCKET}/silver/trips/year={year}/month={month:02d}/")

# fact_trips = (
#     silver.select(
#         F.date_format("pickup_date", "yyyyMMdd").cast("int").alias("date_key"),
#         F.col("pickup_hour").cast("int"),
#         F.col("pu_location_id").cast("int"),
#         F.col("do_location_id").cast("int"),
#         F.col("payment_type_id").cast("int"),
#         F.col("rate_code_id").cast("int"),
#         F.col("vendor_id").cast("int"),
#         F.col("passenger_count").cast("int"),
#         F.col("trip_distance").cast("double"),
#         F.col("trip_duration_min").cast("double"),
#         F.col("fare_amount").cast("double"),
#         F.col("tip_amount").cast("double"),
#         F.col("tolls_amount").cast("double"),
#         F.col("total_amount").cast("double"),
#     )
#     .fillna(
#         {
#             "pu_location_id": -1,
#             "do_location_id": -1,
#             "payment_type_id": -1,
#             "rate_code_id": -1,
#             "vendor_id": -1,
#         }
#     )
# )

# fact_trips.write.mode("overwrite").parquet(
#     f"{BUCKET}/gold/fact_trips/year={year}/month={month:02d}/"
# )

# job.commit()


# Construit la table de faits (silver -> gold) pour un mois : selectionne les cles vers les dimensions
# et les mesures, remplace les cles manquantes par -1, execute les controles qualite avant ecriture,
# et ecrit en Parquet dans gold/fact_trips/year=YYYY/month=MM/.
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

partition_path = f"year={year}/month={month:02d}/"
silver = spark.read.parquet(f"{BUCKET}/silver/trips/{partition_path}")

fact_trips = (
    silver.select(
        F.date_format("pickup_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("pickup_hour").cast("int"),
        F.col("pu_location_id").cast("int"),
        F.col("do_location_id").cast("int"),
        F.col("payment_type_id").cast("int"),
        F.col("rate_code_id").cast("int"),
        F.col("vendor_id").cast("int"),
        F.col("passenger_count").cast("int"),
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

# Mise en cache pour calculer les metriques DQ et ecrire en Parquet sans relire S3
fact_trips.cache()

# --- CONTROLES QUALITE PRE-ECRITURE (WRITE-AUDIT-PUBLISH) ---

silver_stats = silver.agg(
    F.count("*").alias("cnt"),
    F.round(F.sum("total_amount"), 2).alias("total_rev"),
).collect()[0]

gold_stats = fact_trips.agg(
    F.count("*").alias("cnt"),
    F.round(F.sum("total_amount"), 2).alias("total_rev"),
    F.sum(F.when(F.col("date_key").isNull(), 1).otherwise(0)).alias("null_date_key"),
    F.sum(
        F.when(
            F.col("pu_location_id").isNull()
            | F.col("do_location_id").isNull()
            | F.col("payment_type_id").isNull()
            | F.col("rate_code_id").isNull()
            | F.col("vendor_id").isNull(),
            1,
        ).otherwise(0)
    ).alias("null_dim_keys"),
    F.sum(F.when(F.col("total_amount") < 0, 1).otherwise(0)).alias("neg_total_amount"),
    F.sum(F.when(F.col("trip_distance") < 0, 1).otherwise(0)).alias("neg_distance"),
    F.sum(F.when(F.col("trip_duration_min") < 0, 1).otherwise(0)).alias("neg_duration"),
).collect()[0]

print(
    f"Audit Pre-Gold [{year}-{month:02d}] -> "
    f"Silver: {silver_stats['cnt']:,} lignes ({silver_stats['total_rev']} $) | "
    f"Gold: {gold_stats['cnt']:,} lignes ({gold_stats['total_rev']} $)"
)

# 1. Complétude : partition Silver non vide
if silver_stats["cnt"] == 0:
    raise ValueError(f"Echec DQ [{year}-{month:02d}] : la partition Silver est vide.")

# 2. Volumetrie : meme nombre de lignes entre Silver et Gold
if silver_stats["cnt"] != gold_stats["cnt"]:
    raise ValueError(
        f"Echec DQ [{year}-{month:02d}] : ecart de {silver_stats['cnt'] - gold_stats['cnt']} lignes entre Silver et Gold."
    )

# 3. Integrite financiere : somme des revenus identique au centime pres
if silver_stats["total_rev"] != gold_stats["total_rev"]:
    raise ValueError(
        f"Echec DQ [{year}-{month:02d}] : ecart financier "
        f"(Silver={silver_stats['total_rev']} vs Gold={gold_stats['total_rev']})."
    )

# 4. Integrite des cles de dimension : aucune cle nulle (toutes remplacees par -1 et date_key valide)
if gold_stats["null_date_key"] > 0 or gold_stats["null_dim_keys"] > 0:
    raise ValueError(
        f"Echec DQ [{year}-{month:02d}] : cles de dimension nulles detectees "
        f"(date_key={gold_stats['null_date_key']}, dim_keys={gold_stats['null_dim_keys']})."
    )

# 5. Validite metier : aucune mesure negative
if (
    gold_stats["neg_total_amount"] > 0
    or gold_stats["neg_distance"] > 0
    or gold_stats["neg_duration"] > 0
):
    raise ValueError(
        f"Echec DQ [{year}-{month:02d}] : valeurs negatives detectees "
        f"(total_amount={gold_stats['neg_total_amount']}, "
        f"trip_distance={gold_stats['neg_distance']}, "
        f"trip_duration_min={gold_stats['neg_duration']})."
    )

print("Quality check gold OK -> Ecriture dans S3 Gold")

# --- ECRITURE DANS GOLD ---
fact_trips.write.mode("overwrite").parquet(
    f"{BUCKET}/gold/fact_trips/{partition_path}"
)

fact_trips.unpersist()
job.commit()