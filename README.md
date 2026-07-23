# Pipeline de Données Bancaires

Pipeline Big Data complet : **Kafka → Spark → MinIO (Data Lake) → PostgreSQL**, orchestré par **Airflow**.

Ingestion temps réel, nettoyage distribué de données volontairement « sales »,
architecture Médaillon (Bronze/Silver/Gold) et Data Warehouse analytique.

📖 **[Documentation complète →](docs/README.md)**

## Stack

Apache Kafka 3.7 · Apache Spark 3.5.3 · MinIO · PostgreSQL 15 · Apache Airflow 2.9 · Docker Compose

## Ce que fait le pipeline

972 transactions bancaires brutes (doublons, montants et dates multi-formats, valeurs manquantes)
sont ingérées via Kafka, nettoyées par Spark, stockées en Parquet partitionné dans MinIO
(Bronze 972 → Silver 900 → Gold), puis chargées dans PostgreSQL pour l'analyse.

## Démarrage rapide

```bash
cp .env.example .env          # puis adapter les mots de passe
echo "vm.max_map_count=262144" | sudo tee -a /etc/sysctl.conf && sudo sysctl -p

docker compose up postgres -d && sleep 20
docker compose run --rm airflow-init
docker compose up -d && sleep 45

./scripts/download_jars.sh    # télécharge les connecteurs Spark
```

Voir la [documentation complète](docs/README.md) pour le détail.

---
*Projet réalisé par DAISS — 2026*
