## Dataset

### Source

Les données viennent des **NYC Taxi & Limousine Commission (TLC) Trip Record Data**, publiées par la ville de New York.

- Page des données : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Dictionnaire de données (Yellow Taxi) : https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

### Contenu

Le projet utilise les **Yellow Taxi Trip Records** : une ligne par trajet de taxi jaune à New York.

- **Format** : Parquet, un fichier par mois (`yellow_tripdata_YYYY-MM.parquet`)
- **Période chargée** : janvier à mars 2025
- **Volume** : environ 3 à 4 millions de trajets par mois (environ 59 Mo pour janvier 2025)
- **Référentiel des zones** : `taxi_zone_lookup.csv` (265 zones TLC)
- **Accès** : données ouvertes, publiées par la TLC

### Colonnes principales

- `VendorID` : fournisseur du taximètre (1, 2, 6, 7)
- `tpep_pickup_datetime` / `tpep_dropoff_datetime` : début et fin du trajet
- `passenger_count` : nombre de passagers
- `trip_distance` : distance en miles
- `RatecodeID` : code tarif (standard, JFK, Newark, etc.)
- `PULocationID` / `DOLocationID` : zone de départ et d'arrivée
- `payment_type` : mode de paiement (0 à 6)
- `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount` : détail du tarif
- `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee` : surcharges (`cbd_congestion_fee` existe depuis le 5 janvier 2025)
- `store_and_fwd_flag` : trajet conservé en mémoire du véhicule avant envoi (Y/N)

### Codes de référence

Les dimensions du modèle en étoile sont construites à partir du dictionnaire de données.

- **Vendor** : 1 = Creative Mobile Technologies, 2 = Curb Mobility, 6 = Myle Technologies, 7 = Helix
- **Rate code** : 1 = Standard, 2 = JFK, 3 = Newark, 4 = Nassau/Westchester, 5 = Negotiated, 6 = Group ride, 99 = Unknown
- **Payment type** : 0 = Flex Fare, 1 = Credit card, 2 = Cash, 3 = No charge, 4 = Dispute, 5 = Unknown, 6 = Voided trip
- **Zones** : 264 = Unknown, 265 = Outside of NYC

Dans ce projet, `-1` est ajouté dans chaque dimension (« Not provided ») pour les valeurs absentes dans les fichiers sources.

### Points d'attention

- **Pourboires** : `tip_amount` ne contient que les pourboires par carte. Les pourboires en cash ne sont pas enregistrés.
- **`total_amount`** : n'inclut pas les pourboires en cash.
- **Données brutes** : les fichiers contiennent des valeurs aberrantes (distance nulle, tarif négatif, dates hors du mois, passagers à 0). Elles sont filtrées en silver.
- **Types** : certains types varient d'un mois à l'autre (par exemple `passenger_count` en `double` ou en `int`), d'où les `cast` explicites en silver.
- **Casse** : les noms de colonnes du fichier ont des majuscules (`PULocationID`, `Airport_fee`), alors que le dictionnaire écrit `airport_fee`.
- **Retard de publication** : la TLC publie les fichiers avec environ 2 à 3 mois de décalage.

### Récupération

```bash
curl -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet
curl -O https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
```

Dans le pipeline, ces fichiers sont téléchargés par les jobs Glue d'ingestion (`ingest_raw_yellow_trips`, `ingest_raw_zones`) vers la couche `bronze/` du bucket S3.