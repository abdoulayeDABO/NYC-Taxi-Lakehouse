# NYC Taxi Lakehouse

Pipeline **ELT** de bout en bout sur **AWS** : ingestion des trajets de taxis jaunes de New York, nettoyage et contrôle qualité avec **PySpark / AWS Glue**, stockage en **Parquet** sur **S3** selon l'**architecture médaillon** (Bronze → Silver → Gold), modèle dimensionnel en étoile exposé via **Glue Data Catalog** et **Amazon Athena**, visualisé dans un tableau de bord **Amazon QuickSight** et orchestré automatiquement chaque mois.

![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20Athena-FF9900?logo=amazonaws&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?logo=apachespark&logoColor=white)
![Parquet](https://img.shields.io/badge/Format-Parquet-50ABF1)
![QuickSight](https://img.shields.io/badge/BI-QuickSight-232F3E?logo=amazonaws&logoColor=white)

---

## Objectif

Construire un **Data Lakehouse** reproductible qui :

- ingère les fichiers mensuels bruts du NYC TLC ;
- applique des règles de nettoyage et rejette les lignes invalides ;
- produit un **modèle en étoile** prêt pour l'analytique SQL ;
- garantit l'**idempotence** : relancer un mois ne crée aucun doublon ;
- s'exécute de façon **incrémentale** et paramétrée (`--year`, `--month`).

## Source de données

- Données : [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (Yellow Taxi, fichiers Parquet mensuels)
- Dictionnaire : [Data Dictionary – Yellow Trip Records](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

## Architecture

```
            ┌──────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
 TLC  ───▶  │    BRONZE    │ ──▶ │    SILVER    │ ──▶ │     GOLD     │ ──▶ │ QUALITY CHECK│
 Parquet    │  données     │     │  nettoyées,  │     │ modèle en    │     │ Silver = Gold│
 mensuels   │  brutes      │     │  typées,     │     │ étoile       │     │ écart = 0    │
            │              │     │  validées    │     │ (1 fait + 6  │     │              │
            └──────────────┘     └──────────────┘     │  dimensions) │     └──────────────┘
                                         │            └──────┬───────┘
                                         ▼                   ▼
                                   Lignes rejetées    Glue Data Catalog ──▶ Amazon Athena ──▶ QuickSight
```

| Couche | Rôle |
|--------|------|
| **Bronze** | Copie fidèle des données sources, sans transformation. |
| **Silver** | Nettoyage, typage, filtrage des anomalies, déduplication. |
| **Gold** | Modèle dimensionnel en étoile, optimisé pour l'analytique. |

Tout est stocké en **Parquet** sur **Amazon S3**, partitionné par année / mois.

## Stack technique

- **Stockage** : Amazon S3
- **Traitement** : AWS Glue (jobs PySpark)
- **Format** : Apache Parquet
- **Catalogue** : AWS Glue Data Catalog (+ Crawler)
- **Requêtage** : Amazon Athena
- **Visualisation** : Amazon QuickSight
- **Orchestration** : AWS Glue Workflows / Triggers planifiés
- **Langages** : Python, PySpark, SQL

## Modèle de données

- **1 table de faits** : `fact_trips`
- **6 dimensions** associées (temps, localisation, type de paiement, code tarif, fournisseur, etc.)

Base du catalogue : `nyc_taxi_gold`.

## Qualité des données

Les contrôles appliqués lors du passage Bronze → Silver rejettent les lignes invalides (valeurs incohérentes, dates hors période, montants ou distances aberrants, etc.). Les lignes rejetées sont comptabilisées pour assurer la traçabilité.

Un job de **Quality Check** vérifie ensuite que **Silver et Gold contiennent exactement le même nombre de lignes** (écart attendu : `0`), mois par mois.

## Résultats

### Première exécution

| Couche | Lignes |
|--------|-------:|
| Bronze | 11 198 026 |
| Silver | 8 551 848 |
| Gold | 8 551 848 |
| **Rejetées** | **2 646 178 (23,6 %)** |
| Écart Silver / Gold | **0** |

### Contrôle de volume, année 2025 (Silver vs Gold)

| Mois | Silver | Gold | Écart |
|------|-------:|-----:|:-----:|
| 2025-01 | 2 815 578 | 2 815 578 | 0 |
| 2025-02 | 2 656 786 | 2 656 786 | 0 |
| 2025-03 | 3 079 484 | 3 079 484 | 0 |
| 2025-04 | 3 058 150 | 3 058 150 | 0 |
| 2025-05 | 3 191 952 | 3 191 952 | 0 |
| 2025-06 | 2 910 946 | 2 910 946 | 0 |
| 2025-07 | 2 674 058 | 2 674 058 | 0 |
| 2025-08 | 2 511 517 | 2 511 517 | 0 |
| 2025-09 | 2 989 312 | 2 989 312 | 0 |
| 2025-10 | 3 239 707 | 3 239 707 | 0 |
| 2025-11 | 3 001 159 | 3 001 159 | 0 |
| 2025-12 | 2 946 328 | 2 946 328 | 0 |
| **Total 2025** | **35 074 977** | **35 074 977** | **0** |

Quality check Gold : **OK pour les 12 mois de 2025**.

## Orchestration

Le pipeline complet est chaîné dans un **AWS Glue Workflow** :

```
Job Bronze ──SUCCEEDED──▶ Job Silver ──SUCCEEDED──▶ Job Gold ──SUCCEEDED──▶ Job Quality Check
```

- **Déclenchement** : manuel (on-demand) ou planifié (cron mensuel).
- **Paramètres** : `--year` et `--month`, transmis à tous les jobs via les *run properties* du workflow.
- **Idempotence** : relancer un mois écrase uniquement sa partition, sans doublon.

## Requêter avec Athena

La couche Gold est exposée dans le Glue Data Catalog (base `nyc_taxi_gold`) et requêtable en SQL standard :

```sql
SELECT
    f.year,
    f.month,
    COUNT(*)                       AS nb_trajets,
    ROUND(AVG(f.total_amount), 2)  AS panier_moyen
FROM nyc_taxi_gold.fact_trips f
GROUP BY f.year, f.month
ORDER BY f.year, f.month;
```

## Tableau de bord QuickSight

Un tableau de bord **Amazon QuickSight** est branché sur la couche Gold via **Athena** (base `nyc_taxi_gold`). Il permet d'explorer les trajets (volumes mensuels, montants moyens, etc.) sans écrire de SQL.

Le tableau de bord est exporté en PDF à la racine du dépôt : [`rapport.pdf`](./rapport.pdf).

## Captures d'écran

Toutes les captures sont dans le dossier [`screenshots/`](./screenshots).

### Stockage S3

![Buckets S3](./screenshots/buckets.png)

### Jobs Glue

![Jobs Glue](./screenshots/glue_jobs.png)

### Pipeline batch

![Pipeline batch](./screenshots/batch_pipeline.png)

### Pipeline mensuel

![Pipeline mensuel](./screenshots/monthly_pipeline.png)

### Pipeline planifié

![Pipeline planifié](./screenshots/schedule-pipeline.png)

### Étape du workflow

![Étape du workflow](./screenshots/step.png)

### Crawler Glue

![Crawler](./screenshots/crawler.png)

### Résultat du crawler

![Résultat du crawler](./screenshots/crawler_result.png)

### Test Athena

![Test Athena](./screenshots/test_athena.png)

### Résultat Athena

![Résultat Athena](./screenshots/athena_result.png)

## Structure du dépôt

```
nyc-taxi-lakehouse/
├── code/            # Scripts PySpark / jobs Glue (bronze, silver, gold, quality check)
├── data/            # Échantillons / données locales
├── screenshots/     # Captures d'écran (S3, Glue, workflow, Athena)
├── rapport.pdf      # Export PDF du tableau de bord QuickSight
└── README.md
```

## Pistes d'amélioration

- Orchestration avancée avec **AWS Step Functions** (retries, exécution parallèle, alertes **SNS** en cas d'échec du quality check).
- Infrastructure as Code (Terraform / CloudFormation).
- Tests unitaires des transformations PySpark et CI/CD.