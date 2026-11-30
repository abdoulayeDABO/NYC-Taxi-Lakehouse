# NYC Taxi Lakehouse

Pipeline **ELT** de bout en bout sur **AWS** : ingestion des trajets de taxis jaunes de New York, nettoyage et contrôle qualité avec **PySpark / AWS Glue**, stockage en **Parquet** sur **S3** selon l'**architecture médaillon** (Bronze → Silver → Gold), modèle dimensionnel en étoile exposé via **Glue Data Catalog** et **Amazon Athena**, visualisé dans un tableau de bord **Amazon QuickSight** et orchestré automatiquement chaque mois (EventBridge Scheduler + Step Functions).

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

## Stack technique

- **Stockage** : Amazon S3
- **Traitement** : AWS Glue (jobs PySpark)
- **Format** : Apache Parquet
- **Catalogue** : AWS Glue Data Catalog (+ Crawler)
- **Requêtage** : Amazon Athena
- **Visualisation** : Amazon QuickSight
- **Orchestration** : AWS Step Functions + Amazon EventBridge Scheduler
- **Langages** : Python, PySpark, SQL

Les données de chaque couche (Bronze, Silver, Gold) sont stockées en Parquet sur S3, partitionnées par année / mois.

## Modèle de données

- **1 table de faits** : `fact_trips`
- **6 dimensions** associées (temps, localisation, type de paiement, code tarif, fournisseur, etc.)

Base du catalogue : `nyc_yellow_taxi`.

## Résultats

Le pipeline a ingéré **48 722 602 trajets** bruts (couche Bronze) et validé 44 169 909 trajets sur les 12 mois de l'année 2025, avec 0 écart entre les couches Silver et Gold (taux de rétention après nettoyage : 90,66 %)


## Architecture
![Architecture](./screenshots/architecture.png)

## Orchestration
 
**Amazon EventBridge Scheduler** déclenche chaque mois une machine à états **AWS Step Functions**, qui enchaîne les trois jobs Glue :
 
```
EventBridge Scheduler ──▶ Step Functions ──▶ Job Bronze ──▶ Job Silver ──▶ Job Gold
```


- **Déclenchement** : manuel (on-demand) ou planifié (cron mensuel).
- **Paramètres** : `--year` et `--month`, transmis à tous les jobs via les *run properties* du workflow.
- **Idempotence** : relancer un mois écrase uniquement sa partition, sans doublon.
- **Contrôle qualité** : intégré au job Gold. En cas d'échec d'un contrôle, aucune donnée n'est écrite dans Gold et le flux s'arrête en erreur.

## Requêter avec Athena

La couche Gold est exposée dans le Glue Data Catalog et requêtable en SQL standard :

```sql
SELECT
    f.year,
    f.month,
    COUNT(*)                       AS nb_trajets,
    ROUND(AVG(f.total_amount), 2)  AS panier_moyen
FROM nyc_yellow_taxi.fact_trips f
GROUP BY f.year, f.month
ORDER BY f.year, f.month;
```

## Tableau de bord QuickSight

Un tableau de bord **Amazon QuickSight** est branché sur la couche Gold via **Athena**. Il permet d'explorer les trajets (volumes mensuels, montants moyens, etc.) sans écrire de SQL.

Le tableau de bord est exporté en PDF à la racine du dépôt : [`rapport.pdf`](./rapport.pdf).

## Captures d'écran

Toutes les captures sont dans le dossier [`screenshots/`](./screenshots).

### Stockage S3

![Buckets S3](./screenshots/buckets.png)

### Jobs Glue

![Jobs Glue](./screenshots/glue_jobs.png)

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
├── code/            # Scripts PySpark / jobs Glue
├── data/            # Échantillons / données locales
├── screenshots/     # Captures d'écran (S3, Glue, workflow, Athena)
├── rapport.pdf      # Export PDF du tableau de bord QuickSight
└── README.md
```

## Pistes d'amélioration

- Intégrer le contrôle qualité au workflow, avec alerte **Email** en cas d'écart.
- Ajouter des retries et des alertes **Email** dans la machine à états Step Functions.
- Infrastructure as Code (Terraform / CloudFormation).
- Tests unitaires des transformations PySpark et CI/CD.