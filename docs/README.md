# Pipeline de Données Bancaires — Kafka · Spark · MinIO · PostgreSQL · Airflow

> Pipeline Big Data complet de bout en bout : ingestion temps réel, nettoyage distribué, Data Lake en architecture Médaillon et Data Warehouse analytique. Déployé sur une VM Ubuntu 24.04 (Proxmox) avec Docker Compose.

**Auteur :** DAISS · **Édition :** 2026

---

## Sommaire

**Prise en main**
1. [Vue d'ensemble](#1-vue-densemble)
2. [Architecture](#2-architecture)
3. [Installation et démarrage rapide](#3-installation-et-démarrage-rapide)
4. [Structure du projet](#4-structure-du-projet)

**Composants**
5. [Infrastructure Docker](#5-infrastructure-docker)
6. [Ingestion — Kafka](#6-ingestion--kafka)
7. [Traitement — Spark](#7-traitement--spark)
8. [Stockage — MinIO (Data Lake)](#8-stockage--minio-data-lake)
9. [Restitution — PostgreSQL (Data Warehouse)](#9-restitution--postgresql-data-warehouse)
10. [Orchestration — Airflow](#10-orchestration--airflow)
11. [Visualisation — Metabase](#11-visualisation--metabase)

**Annexes**
12. [Résultats et insights métier](#12-résultats-et-insights-métier)
13. [Journal des incidents](#13-journal-des-incidents)
14. [Aide-mémoire des commandes](#14-aide-mémoire-des-commandes)
15. [Glossaire](#15-glossaire)
16. [Publier le projet sur GitHub](#16-publier-le-projet-sur-github)

---

## 1. Vue d'ensemble

### Objectif

Construire un pipeline de données bancaires reproductible de A à Z, depuis un fichier CSV volontairement « sale » jusqu'à des tables analytiques exploitables, en utilisant la stack Big Data moderne.

### Le jeu de données

972 transactions bancaires fictives (Côte d'Ivoire) générées avec des défauts réalistes :

| Défaut injecté | Volume |
|---|---|
| Doublons (`id_transaction` répétés) | 72 |
| Montants en 4 formats différents | ~50 % |
| Dates en 4 formats différents | 100 % |
| Casse incohérente (type, devise, agence, noms) | 100 % |
| Valeurs manquantes (montant, agence, nom, libellé) | ~20 % |

### Résultat obtenu

```
972 lignes brutes  →  Bronze (972, archivé tel quel)
                   →  Silver (900, nettoyé et dédoublonné)
                   →  Gold   (3 tables d'agrégats métier)
                   →  PostgreSQL (4 tables analytiques)
```

### Stack technique

| Rôle | Outil | Version |
|---|---|---|
| Ingestion / bus de messages | Apache Kafka (mode KRaft) | 3.7.0 |
| Traitement distribué | Apache Spark | 3.5.3 |
| Data Lake (objet, S3-compatible) | MinIO | latest |
| Data Warehouse | PostgreSQL | 15 |
| Orchestration | Apache Airflow | 2.9.0 |
| Visualisation (BI) | Metabase | latest |
| Conteneurisation | Docker + Docker Compose | — |

---

## 2. Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│  transactions_banque_brutes.csv  (972 lignes, données sales)     │
└───────────────────────────┬──────────────────────────────────────┘
                            │  producer.py (kafka-python)
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│  KAFKA — topic « banque-transactions » (3 partitions)            │
│  Tampon temporaire · rétention 30 j                              │
└───────────────────────────┬──────────────────────────────────────┘
                            │  spark-submit (lecture batch)
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│  SPARK — décodage JSON, nettoyage, agrégations                   │
└───────┬───────────────────────────────────────────────┬──────────┘
        │                                               │
        ▼                                               ▼
┌───────────────────────────────────┐    ┌─────────────────────────┐
│  MINIO — Data Lake (Parquet)      │    │  POSTGRESQL — DWH       │
│   • bronze/  972 l. (brut)        │    │   silver_transactions   │
│   • silver/  900 l. (nettoyé)     │    │   gold_activite_agence  │
│   • gold/    3 tables (agrégats)  │    │   gold_profil_client    │
└───────────────────────────────────┘    │   gold_synthese_type    │
                                         └─────────────┬───────────┘
                                                       │
                                                       ▼
                                              Metabase / DBeaver
        ┌──────────────────────────────────────────────────┐
        │  AIRFLOW — orchestration et planification du DAG  │
        └──────────────────────────────────────────────────┘
```

### Le principe Médaillon (Bronze / Silver / Gold)

| Couche | Contenu | Rôle |
|---|---|---|
| **Bronze** | Données brutes telles qu'ingérées, doublons inclus | Archive durable, rejouabilité, audit |
| **Silver** | Données nettoyées, standardisées, dédoublonnées | Source de vérité pour l'analyse |
| **Gold** | Agrégats métier pré-calculés | Alimentation directe des dashboards |

> **Pourquoi Bronze est indispensable** — Kafka n'est qu'un tampon temporaire. Bronze est l'archive qui permet de rejouer tout le pipeline si un bug est découvert dans la logique de nettoyage, sans redemander les données à la source. En banque, c'est aussi une exigence d'audit.

---

## 3. Installation et démarrage rapide

### Prérequis

| Élément | Valeur utilisée |
|---|---|
| OS | Ubuntu 24.04 |
| RAM | 8 Go (7,2 Go disponibles) |
| CPU | 6 vCPU |
| Disque | 48 Go |
| Docker | 26.x + plugin Compose v2 |

### Installation

```bash
# 1. Docker (dépôt officiel)
sudo apt update && sudo apt install -y ca-certificates curl gnupg
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt update && sudo apt install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER && newgrp docker

# 2. Réglage noyau requis par Kafka et MinIO
echo "vm.max_map_count=262144" | sudo tee -a /etc/sysctl.conf
sudo sysctl -p

# 3. Environnement Python pour le producer
sudo apt install -y python3-venv python3-pip
cd ~/pipeline-banque
python3 -m venv venv && source venv/bin/activate
pip install kafka-python pandas
```

### Démarrage

```bash
cd ~/pipeline-banque

# Ordre important : PostgreSQL doit être prêt avant l'init Airflow
docker compose up postgres -d && sleep 20
docker compose run --rm airflow-init
docker compose up -d && sleep 45
docker compose ps
```

### Exécution du pipeline

```bash
# 1. Créer le topic (une seule fois)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create \
  --topic banque-transactions --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092

# 2. Alimenter Kafka
source venv/bin/activate
python scripts/producer.py

# 3. Lancer le traitement Spark
./scripts/run_spark.sh

# — ou, via Airflow (orchestration automatique) —
docker exec airflow-scheduler airflow dags unpause pipeline_banque
docker exec airflow-scheduler airflow dags trigger pipeline_banque
```

### Interfaces web

| Service | URL | Identifiants |
|---|---|---|
| Kafka UI | `http://IP_VM:8080` | — |
| Spark Master | `http://IP_VM:8081` | — |
| MinIO Console | `http://IP_VM:9001` | `minioadmin` / `minioadmin123` |
| Airflow | `http://IP_VM:8083` | `admin` / `admin123` |
| Metabase | `http://IP_VM:3000` | compte créé au 1er lancement |
| PostgreSQL | `IP_VM:5432` | `banque_user` / `banque_pass123` — base `banque_dw` |

---

## 4. Structure du projet

```
pipeline-banque/
├── docker-compose.yml          # Définition des 8 services
├── .env                        # Variables d'environnement
├── data/
│   └── transactions_banque_brutes.csv
├── postgres/
│   └── init.sql                # Schéma initial du Data Warehouse
├── scripts/
│   ├── producer.py             # Producer Kafka (tourne sur la VM)
│   └── run_spark.sh            # Lanceur spark-submit avec les JARs
├── spark/
│   └── jobs/
│       ├── transformation.py   # Job Spark principal
│       └── jars/               # Connecteurs (Kafka, S3A, JDBC)
├── airflow/
│   ├── dags/                   # DAGs d'orchestration
│   ├── logs/
│   └── plugins/
└── docs/
    └── README.md               # Ce document
```

---

## 5. Infrastructure Docker

### Notions fondamentales

**Structure du fichier Compose.** `services:` décrit chaque conteneur, `volumes:` les stockages persistants. Une commande `docker compose up -d` lance l'ensemble.

**Ports `"HÔTE:CONTENEUR"`.** Gauche = port sur la VM (accessible de l'extérieur), droite = port à l'intérieur du conteneur.

**DNS interne Docker.** Compose crée un réseau (`pipeline-banque_default`) doté d'un DNS interne : chaque **nom de service** devient une adresse résolvable entre conteneurs.

```bash
docker exec kafka-ui ping -c 3 kafka      # fonctionne
docker exec kafka-ui ping -c 3 postgre    # échoue : le service s'appelle "postgres"
docker exec kafka-ui ping -c 3 spark      # échoue : c'est "spark-master"
```

> ⚠️ **Règle des adresses — à retenir absolument**
> - Client **dans un conteneur** → `kafka:9092`, `postgres:5432`, `minio:9000`
> - Client **sur la VM (hors Docker)** → `localhost:9094`, `localhost:5432`, `localhost:9000`

**Healthcheck.** Un conteneur « démarré » n'est pas forcément « prêt ». Le healthcheck exécute une commande de test périodique pour confirmer que le service répond réellement → statut `(healthy)`.

**`depends_on … condition: service_healthy`.** Attend que la dépendance soit *healthy* avant de démarrer le service. Sans cela, Airflow tenterait de créer ses tables avant que PostgreSQL accepte les connexions.

**Initialisation PostgreSQL.** L'image officielle exécute les `.sql` de `/docker-entrypoint-initdb.d/` **uniquement si le dossier de données est vide** (premier démarrage). Les données étant dans un volume persistant, `init.sql` ne se rejoue pas ensuite. Pour forcer : `docker compose down -v` (le `-v` supprime les volumes).

### Configuration Kafka (mode KRaft, sans Zookeeper)

```yaml
- KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094
- KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092,EXTERNAL://localhost:9094
- KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
- KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
- KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093
- KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
- KAFKA_LOG_RETENTION_HOURS=720
- CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk
```

| Variable | Rôle |
|---|---|
| `LISTENERS` | Ports d'écoute : 9092 clients internes, 9093 consensus KRaft, 9094 clients externes |
| `ADVERTISED_LISTENERS` | **La plus piégeuse** — l'adresse que Kafka *annonce* aux clients pour le recontacter |
| `REPLICATION_FACTOR=1` | Une copie par message (un seul broker) |
| `LOG_RETENTION_HOURS` | Durée de conservation des messages (720 h = 30 j) |
| `CLUSTER_ID` | Identifiant unique du cluster KRaft |

---

## 6. Ingestion — Kafka

### Concepts

| Terme | Définition |
|---|---|
| **Topic** | Canal nommé où les messages sont publiés et consommés |
| **Partition** | Sous-division d'un topic permettant le parallélisme (3 ici) |
| **Offset** | Position d'un message dans une partition — **compteur qui ne recule jamais** |
| **Producer / Consumer** | Client qui publie / qui lit |
| **Broker** | Serveur Kafka stockant et distribuant les messages |

> **Kafka n'est pas une base de données, c'est un tampon temporaire.** Les messages sont purgés après la durée de rétention configurée. D'où la nécessité de persister dans Bronze.

### Le producer (`scripts/producer.py`)

Logique en 5 blocs :

1. **Imports** — `pandas`, `json`, `time`, `KafkaProducer`
2. **Connexion**
   ```python
   producer = KafkaProducer(
       bootstrap_servers='localhost:9094',
       value_serializer=lambda v: json.dumps(v).encode('utf-8')
   )
   ```
   Le serializer convertit dict Python → JSON → bytes (Kafka ne transporte que des bytes).
3. **Lecture CSV** — `dtype=str` et `keep_default_na=False` pour **préserver le brut**. Principe Bronze : le producer transporte, il ne nettoie pas.
4. **Boucle d'envoi** — `df.iterrows()` → `ligne.to_dict()` → `producer.send(topic, value=message)`, avec `time.sleep(0.05)` pour simuler un flux temps réel.
5. **Fermeture** — `producer.flush()` (vide le buffer, sinon perte des derniers messages) puis `close()`.

### Vérifications

```bash
# Lister / décrire les topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic banque-transactions --bootstrap-server localhost:9092

# Lire des messages depuis le début
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic banque-transactions \
  --bootstrap-server localhost:9092 --from-beginning --max-messages 5

# Compter les messages disponibles
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
  --topic banque-transactions --time -2   # earliest (plus ancien disponible)
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
  --topic banque-transactions --time -1   # latest (prochain offset)
```

> Si `earliest == latest`, il n'y a **rien à lire** — les messages ont été purgés par la rétention.

---

## 7. Traitement — Spark

### Les connecteurs (JARs)

Spark ne sait nativement ni lire Kafka, ni écrire en S3, ni parler à PostgreSQL. Six JARs sont requis dans `spark/jobs/jars/` :

| JAR | Version | Usage |
|---|---|---|
| `spark-sql-kafka-0-10_2.12` | 3.5.3 | Connecteur Kafka |
| `kafka-clients` | **3.4.1** | Client Kafka (suit la numérotation *de Kafka*, pas de Spark) |
| `commons-pool2` | 2.11.1 | Pool de connexions |
| `spark-token-provider-kafka-0-10_2.12` | 3.5.3 | Authentification Kafka |
| `hadoop-aws` | **3.3.4** | Connecteur S3A — doit matcher la version Hadoop de Spark |
| `aws-java-sdk-bundle` | 1.12.262 | SDK AWS (~267 Mo) |
| `postgresql` | 42.7.3 | Driver JDBC |

> **Règle d'or des versions** — le connecteur doit correspondre **exactement** aux versions de Spark et Scala. Toujours vérifier avant de télécharger :
> ```bash
> docker exec spark-master ls /opt/spark/jars/ | grep hadoop-client-api   # version Hadoop
> docker exec spark-master curl -sI <url_du_jar> | head -1                # doit renvoyer 200
> ```

**`--jars` plutôt que `--packages`.** Le premier pointe des fichiers locaux (robuste), le second déclenche une résolution Maven à la volée (fragile, sujette aux blocages).

### Structure du job (`spark/jobs/transformation.py`)

> **Ordre impératif :** SparkSession → lecture Kafka (`df_kafka`) → décodage JSON (`df_json`) → **écriture Bronze** → transformations (`df_clean`) → Silver/Gold → PostgreSQL. Une variable doit exister avant d'être utilisée.

**1. SparkSession avec configuration S3A**

```python
spark = SparkSession.builder \
    .appName("TransformationBanque") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")
```

- Le préfixe **`spark.hadoop.`** est obligatoire (transmet l'option à la couche Hadoop) — sans lui, l'option est ignorée silencieusement.
- **`path.style.access=true`** est obligatoire pour MinIO (`endpoint/bucket` au lieu de `bucket.endpoint` chez AWS).
- La configuration S3A ne peut se faire **qu'à la création** de la session.

**2. Lecture Kafka en batch**

```python
df_kafka = spark.read.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "banque-transactions") \
    .option("startingOffsets", "earliest") \
    .load()
```

`read` = batch, `readStream` = streaming continu. `earliest` pour lire tout l'historique.

**3. Décodage JSON**

Kafka ne renvoie pas le JSON directement mais une structure technique (`key`, `value` en **bytes**, `topic`, `partition`, `offset`, `timestamp`) :

```python
schema = StructType([
    StructField("id_transaction", StringType()),
    # … les 11 champs, tous en StringType (Bronze = tout en texte)
])

df_json = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")     # éclate la structure en colonnes
```

### Transformations appliquées

| Défaut | Exemples | Solution |
|---|---|---|
| Montants multi-formats | `6132263`, `4820193,07`, `3 864 546 FCFA`, vide | 3 `regexp_replace` (espaces, « FCFA », virgule→point) puis `.cast("double")` |
| Dates multi-formats | `14/12/2024`, `2024-01-20`, `2024/11/10`, `13-01-2024` | `coalesce()` de 4 `to_date()` — le premier format qui matche gagne |
| Casse type_operation | `virement`, `VIREMENT`, `Depot`, `DEP`, `PAI` | `upper(trim())` puis `when(startswith("VIR"), "VIREMENT")…` |
| Casse devise / agence | `Xof`, `xof` / `yopougon`, `ABOBO` | `upper()` / `initcap()` |
| Chaînes vides ≠ NULL | `""` dans devise, agence, libellé | `when(trim(col)=="", None)` puis `fillna({…})` |
| Doublons | 72 `id_transaction` répétés | `dropDuplicates(["id_transaction"])` |

**Colonnes dérivées ajoutées :** `annee`, `mois`, `trimestre`, `jour_semaine`, `nom_complet`, `categorie_montant` (PETITE / MOYENNE / GRANDE / TRES_GRANDE / INDETERMINE), `alerte_montant` (booléen, > 5 M FCFA), `date_traitement`.

### Patterns Spark essentiels

```python
# SI / SINON
when(condition, valeur).when(cond2, val2).otherwise(defaut)

# Essayer plusieurs formats de date, garder le premier qui fonctionne
coalesce(to_date(c, "dd/MM/yyyy"), to_date(c, "yyyy-MM-dd"), …)

# Compter conditionnellement (astuce classique)
spark_sum(when(col("alerte_montant"), 1).otherwise(0))

# Détecter les doublons
df.groupBy("cle").agg(count("*").alias("nb")).filter(col("nb") > 1)

# Dédoublonner sur UNE clé — sans l'argument, Spark compare TOUTES les colonnes
df.dropDuplicates(["id_transaction"])

# Utiliser startswith plutôt que == : couvre les variantes présentes et futures
when(col("type").startswith("VIR"), "VIREMENT")
```

> **Évaluation paresseuse (lazy).** Les `withColumn` n'exécutent rien immédiatement : Spark empile les instructions et ne calcule qu'au moment d'une **action** (`show`, `count`, `write`). Cela lui permet d'optimiser tout le plan avant exécution.

> **Contrôles qualité.** Après chaque transformation critique, ajouter un `.distinct().show()` ou un `.filter(…).count()`. C'est ainsi qu'ont été détectés les résidus `PAI` et `Port-bouet`.

---

## 8. Stockage — MinIO (Data Lake)

### Écriture partitionnée

```python
df_silver.write \
    .mode("overwrite") \
    .partitionBy("annee", "mois") \
    .parquet("s3a://silver/transactions")
```

Crée l'arborescence `annee=2024/mois=1/`, `annee=2024/mois=2/`… Une requête filtrant sur janvier ne lit que le dossier concerné.

> ⚠️ **Small files problem** — avec 900 lignes réparties sur 12 partitions (8 Ko chacune), le Parquet ne compresse pas mieux que le CSV : les métadonnées embarquées pèsent proportionnellement trop. **Règle : ne partitionner que si chaque partition atteint ~128 Mo.**

Le fichier **`_SUCCESS`** (0 octet) écrit par Spark signale que le job s'est terminé sans erreur. Les outils en aval doivent vérifier sa présence avant de lire.

### Formats de fichiers

| Format | Type | Avantage |
|---|---|---|
| CSV / JSON | Texte | Lisible, universel, mais volumineux et sans typage |
| **Parquet** | Colonne, binaire | Compression forte, lecture rapide, **schéma embarqué** |
| Avro | Ligne, binaire | Adapté au streaming, schéma évolutif |
| ORC | Colonne, binaire | Optimisé pour Hive |

### Agrégations Gold produites

| Table | Contenu | Lignes |
|---|---|---|
| `activite_par_agence` | nb transactions, montant total/moyen, clients actifs, alertes — par agence/mois | 132 |
| `profil_client` | nb transactions, montant total, dernière opération, alertes — par compte | 891 |
| `synthese_par_type` | nb transactions, montant total — par type d'opération/mois | 48 |

### Vérifications

```bash
docker exec minio mc alias set local http://localhost:9000 minioadmin minioadmin123
docker exec minio mc ls --recursive local/silver/
docker exec minio mc du local/silver/
```

---

## 9. Restitution — PostgreSQL (Data Warehouse)

### Écriture JDBC

```python
url_pg = "jdbc:postgresql://postgres:5432/banque_dw"
props_pg = {"user": "banque_user", "password": "banque_pass123",
            "driver": "org.postgresql.Driver"}

df_silver.write.jdbc(url_pg, "silver_transactions_spark", mode="overwrite", properties=props_pg)
```

### Type des montants : `decimal`, jamais `double`

```python
spark_round(spark_sum("montant_fcfa"), 2).cast("decimal(18,2)").alias("montant_total")
```

Sans ce cast, les montants s'affichent en notation scientifique (`1.1204342745E8`) — illisible pour le métier.

> **Règle d'or : `decimal(18,2)` pour l'argent, jamais `float`/`double`** (arrondis binaires imprécis).

### Modes de chargement

| Mode | Comportement | Cas d'usage |
|---|---|---|
| `overwrite` | Écrase la table | Référentiels, agrégats recalculés |
| `append` | Ajoute les lignes | Faits transactionnels historisés |
| upsert | Insère ou met à jour | Dimensions évolutives (via table temporaire + `ON CONFLICT`) |

### Se connecter

```bash
# Ligne de commande
docker exec -it postgres psql -U banque_user -d banque_dw
# Commandes psql : \dt (tables) · \d table (structure) · \q (quitter)

# Requête directe
docker exec postgres psql -U banque_user -d banque_dw -c "SELECT COUNT(*) FROM silver_transactions_spark;"
```

**Client graphique (DBeaver, pgAdmin)** — hôte : IP de la VM · port : `5432` · base : `banque_dw` · user : `banque_user` · mdp : `banque_pass123`.

### Requêtes utiles

```sql
-- Top agences par chiffre d'affaires
SELECT agence, SUM(nb_transactions) AS total_tx, SUM(montant_total) AS ca
FROM gold_activite_agence GROUP BY agence ORDER BY ca DESC LIMIT 5;

-- Répartition par type d'opération
SELECT type_operation, SUM(nb_transactions) AS nb, SUM(montant_total) AS montant
FROM gold_synthese_type GROUP BY type_operation ORDER BY montant DESC;

-- Anomalie : comptes rattachés à plusieurs titulaires
SELECT num_compte, COUNT(DISTINCT nom_complet) AS nb_titulaires
FROM silver_transactions_spark GROUP BY num_compte
HAVING COUNT(DISTINCT nom_complet) > 1 ORDER BY nb_titulaires DESC;
```

---

## 10. Orchestration — Airflow

### Le concept de DAG

Un **DAG** (Directed Acyclic Graph) est un fichier Python déposé dans `airflow/dags/`, décrivant les tâches et leurs dépendances. Airflow scanne le dossier automatiquement.

- **Orienté** — les tâches suivent un ordre
- **Acyclique** — pas de boucle possible
- **Graphe** — tâches et dépendances forment un réseau

### Apport concret

| Sans Airflow | Avec Airflow |
|---|---|
| Lancement manuel | Exécution planifiée automatique |
| Aucune visibilité sur les échecs | Interface visuelle (vert/rouge) + logs |
| Tout à refaire en cas d'erreur | Reprise à la tâche défaillante |
| Pas d'historique | Historique complet des exécutions |
| Pas d'alerte | Notifications d'échec |

### Prérequis : permettre à Airflow de piloter Docker

Airflow tourne dans un conteneur et doit lancer `docker exec spark-master …`. Il faut donc lui donner accès au démon Docker de la VM :

```yaml
    user: "0:0"                     # root, requis pour accéder au socket
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
      - /usr/bin/docker:/usr/bin/docker:ro    # le binaire docker, monté en lecture seule
```

> ⚠️ **Sécurité** — monter le socket Docker donne au conteneur un contrôle total sur la machine hôte. Acceptable en développement ; en production, préférer SSH, `SparkSubmitOperator` ou l'exécuteur Kubernetes.

Vérification :
```bash
docker exec airflow-scheduler docker ps --format "{{.Names}}"   # doit lister les 8 conteneurs
```

### Structure du DAG (`airflow/dags/pipeline_banque_dag.py`)

```python
default_args = {
    'owner': 'daiss',
    'depends_on_past': False,
    'retries': 2,                          # 2 nouvelles tentatives auto
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='pipeline_banque',
    default_args=default_args,
    start_date=datetime(2026, 7, 1),       # doit être dans le PASSÉ
    schedule='0 2 * * *',                  # cron : tous les jours à 2h00
    catchup=False,                         # ne PAS rattraper les runs manqués
    tags=['banque', 'spark', 'kafka'],
) as dag:

    verifier_kafka     = BashOperator(task_id='verifier_kafka',     bash_command="…")
    lancer_spark       = BashOperator(task_id='lancer_spark',       bash_command="…")
    verifier_resultats = BashOperator(task_id='verifier_resultats', bash_command="…")

    verifier_kafka >> lancer_spark >> verifier_resultats
```

### Paramètres critiques

| Paramètre | Piège |
|---|---|
| `start_date` | Doit être dans le **passé**, sinon le DAG ne se déclenche jamais |
| `catchup=False` | À `True`, Airflow rattraperait **toutes** les exécutions manquées depuis `start_date` (des dizaines d'un coup) |
| `retries` | Relance automatique en cas d'échec transitoire — l'un des apports majeurs d'un orchestrateur |
| `a >> b` | Définit l'ordre : `b` ne démarre que si `a` a **réussi** |

### Les 3 tâches du pipeline

| Tâche | Rôle |
|---|---|
| `verifier_kafka` | Vérifie que le topic contient des messages (`exit 1` sinon → Spark ne démarre pas inutilement) |
| `lancer_spark` | Exécute le `spark-submit` complet avec les 7 JARs |
| `verifier_resultats` | Compte les lignes des tables PostgreSQL pour valider le chargement |

### États des tâches dans l'interface

| Couleur | État | Signification |
|---|---|---|
| ⬜ Blanc | `no_status` | Pas encore planifiée |
| 🟧 Orange | `queued` / `scheduled` | En attente d'un slot d'exécution |
| 🟦 Bleu clair | `running` | En cours |
| 🟩 Vert | `success` | Réussie |
| 🟥 Rouge | `failed` | Échec |
| 🟨 Jaune | `up_for_retry` | Va être relancée automatiquement |

### Commandes CLI utiles

```bash
docker exec airflow-scheduler airflow dags list                    # lister les DAGs
docker exec airflow-scheduler airflow dags list-import-errors      # erreurs de syntaxe
docker exec airflow-scheduler airflow dags reserialize             # forcer un rescan
docker exec airflow-scheduler airflow dags unpause pipeline_banque # activer
docker exec airflow-scheduler airflow dags trigger pipeline_banque # lancer maintenant
docker exec airflow-scheduler airflow tasks states-for-dag-run pipeline_banque <run_id>
docker exec airflow-scheduler airflow tasks logs pipeline_banque <task_id> <run_id>
```

---

## 11. Visualisation — Metabase

Metabase est un outil de Business Intelligence connecté au Data Warehouse PostgreSQL. Il permet de construire des tableaux de bord de direction par simple clic, sans écrire de SQL.

### Ajout au docker-compose

Metabase stocke sa propre configuration (dashboards, utilisateurs) dans une base PostgreSQL dédiée, séparée des données bancaires :

```bash
# Créer la base de config de Metabase
docker exec postgres psql -U banque_user -d banque_dw -c "CREATE DATABASE metabase_db;"
```

Bloc du service dans `docker-compose.yml` :

```yaml
  metabase:
    image: metabase/metabase:latest
    container_name: metabase
    ports:
      - "3000:3000"
    environment:
      - MB_DB_TYPE=postgres
      - MB_DB_DBNAME=metabase_db
      - MB_DB_PORT=5432
      - MB_DB_USER=banque_user
      - MB_DB_PASS=banque_pass123
      - MB_DB_HOST=postgres          # nom du service, DNS Docker
    depends_on:
      postgres:
        condition: service_healthy
    restart: unless-stopped
```

> Les variables `MB_DB_*` indiquent à Metabase où stocker sa config. `MB_DB_TYPE=postgres` évite sa base interne H2 (fragile). `MB_DB_HOST=postgres` = le nom du service Docker.

### Premier démarrage

```bash
docker compose up -d metabase
# Le premier lancement est lent (~60-90 s : Metabase crée ses tables de config)
```

Interface sur `http://IP_VM:3000`. Le **compte administrateur se crée à la première connexion** via l'assistant de bienvenue (email + mot de passe choisis par l'utilisateur) — il n'est pas défini dans le docker-compose.

> Retrouver l'email du compte admin : `docker exec postgres psql -U banque_user -d metabase_db -c "SELECT email, first_name FROM core_user;"`

### Connexion au Data Warehouse

Dans l'assistant ou via *Admin → Bases de données → Ajouter* :

| Champ | Valeur |
|---|---|
| Type | PostgreSQL |
| Hôte | `postgres` (nom du service, **pas** `localhost`) |
| Port | `5432` |
| Base | `banque_dw` |
| Utilisateur | `banque_user` |
| Mot de passe | `banque_pass123` |

### Concepts Metabase

| Terme | Définition |
|---|---|
| **Question** | Une visualisation unique (un graphique, un nombre, un tableau) |
| **Résumer** | Agrégation (Nombre de lignes, Somme, Moyenne…), équivalent du `GROUP BY` |
| **par** | La colonne de regroupement (pour les graphiques) |
| **Filtre** | Restriction des données (ex. `alerte_montant = true`) |
| **Collection** | Dossier regroupant questions et dashboards |
| **Tableau de bord** | Assemblage de plusieurs questions en une vue unique |

### KPIs du tableau de bord de direction

| KPI | Type | Source | Résultat |
|---|---|---|---|
| Nombre total de transactions | Nombre | silver_transactions_spark | 900 |
| Montant total traité (FCFA) | Nombre | silver (somme `montant_fcfa`) | ~3,4 Md |
| Transactions en alerte (>5M) | Nombre | silver (filtre `alerte_montant`) | 346 |
| Chiffre d'affaires par agence | Barres | gold_activite_agence | — |
| Répartition par type d'opération | Camembert | gold_synthese_type | DEPOT 33% · VIREMENT 30% · PAIEMENT 19% · RETRAIT 18% |
| Top 10 comptes à surveiller | Tableau | gold_profil_client | — |

Le graphique par agence fait immédiatement ressortir l'anomalie `AGENCE_INCONNUE` — un dashboard bien conçu rend les problèmes de qualité visibles en un coup d'œil.

---

## 12. Résultats et insights métier

### Volumétrie du pipeline

| Étape | Lignes | Observation |
|---|---|---|
| Source CSV | 972 | Données brutes |
| Bronze | 972 | Archivé tel quel |
| Silver | 900 | 72 doublons supprimés |
| Gold | 132 / 891 / 48 | Trois tables d'agrégats |

### Répartition par catégorie de montant

| Catégorie | Nombre | Part |
|---|---|---|
| TRÈS GRANDE (> 5 M) | 346 | 38 % |
| GRANDE (1–5 M) | 292 | 32 % |
| **INDÉTERMINÉE** | **192** | **21 %** |
| MOYENNE (100 k–1 M) | 59 | 7 % |
| PETITE (< 100 k) | 11 | 1 % |

### Anomalies détectées par le pipeline

| Anomalie | Ampleur | Interprétation |
|---|---|---|
| Transactions sans montant | 192 (21 %) | Défaut de saisie à la source — à remonter au métier |
| Transactions sans agence | ~25 % | `AGENCE_INCONNUE` domine le classement des agences |
| Comptes à plusieurs titulaires | plusieurs cas | Erreur de saisie ou fraude potentielle |
| Transactions > 5 M FCFA | 346 | Marquées `alerte_montant = true` pour la conformité |

> Ces constats illustrent la valeur d'un pipeline : au-delà du nettoyage technique, il **révèle des problèmes de qualité invisibles dans le système source**.

---

## 13. Journal des incidents

> Section la plus utile en pratique : elle fait gagner un temps considérable lors d'un redéploiement ou d'une reproduction sur une autre machine.

### Infrastructure

**#1 — `airflow users create` mal interprété par bash**
Symptôme : `--username: command not found`.
Cause : commande `bash -c` multiligne dans le YAML sans continuation explicite.
Résolution : écrire la commande sur une seule ligne logique.

**#2 — Images Bitnami introuvables**
Symptôme : `docker.io/bitnami/kafka:3.7: not found`.
Cause : Bitnami a migré ses images de Docker Hub vers `ghcr.io`.
Résolution : images officielles `apache/kafka:3.7.0` et `apache/spark:3.5.3`.
→ **Toujours tester `docker pull image:tag` isolément avant de bâtir une config autour.**

**#3 — `ghcr.io` refusé (`error from registry: denied`)**
Cause probable : restriction d'accès anonyme depuis le réseau de la VM.
Résolution : basculer sur les images officielles Apache.

**#4 — Conflit de port 8082**
Résolution : Airflow webserver déplacé sur `8083`.

**#11 — Conteneurs arrêtés après reboot de la VM**
Symptôme : seuls les services Airflow tournent ; log Spark `RECEIVED SIGNAL TERM`.
Diagnostic : `SIGTERM` = arrêt propre, pas un crash. Seuls les services avec `restart: unless-stopped` étaient revenus → la VM avait redémarré.
Résolution : `docker compose up -d`. Les volumes persistants préservent les données.
→ **Amélioration : ajouter `restart: unless-stopped` à tous les services.**

### Kafka

**#5 — `KafkaTimeoutError: Failed to update metadata after 60.0 secs`**
Symptôme : le producer lit le CSV mais échoue à envoyer le premier message.
Cause : **le piège classique de Kafka.** Le producer se connecte à `localhost:9092`, Kafka répond avec son adresse annoncée `kafka:9092`. Or le script tourne **sur la VM, hors Docker** : `kafka` n'y est pas résolvable.
Résolution : ajouter un **second listener externe** (`EXTERNAL://:9094` + `EXTERNAL://localhost:9094`), exposer le port 9094, utiliser `bootstrap_servers='localhost:9094'`.

**#10 — Spark lit 0 message alors que les offsets affichent 972**
Diagnostic : comparer `--time -2` (earliest) et `--time -1` (latest) → les deux à 972, donc rien à lire.
Cause : `LOG_RETENTION_HOURS=48` avait purgé les messages. Un **offset ne recule jamais** (comme un compteur kilométrique) : il reste à 972 même après suppression.
Résolution : rétention portée à 720 h, relancer le producer.
→ **Kafka est un tampon, pas une base de données.**

**#12 — `kafka.tools.GetOffsetShell` introuvable**
Cause : classe déplacée vers `org.apache.kafka.tools` en Kafka 3.7.
Résolution : utiliser `kafka-get-offsets.sh`.
→ Lister les outils : `docker exec kafka ls /opt/kafka/bin/`.

### Spark

**#6 — `spark-submit --packages` bloqué sur « resolving dependencies »**
Diagnostic : tester chaque JAR avec `curl -sI` → `kafka-clients:3.5.3` renvoie **404**.
Cause : `kafka-clients` suit la numérotation **de Kafka**, pas de Spark. Spark 3.5.3 embarque `kafka-clients` **3.4.1**.
Résolution : télécharger manuellement les JARs aux bonnes versions et utiliser `--jars`.

**#7 — Téléchargement de JAR silencieusement échoué**
Symptôme : `ls` ne montre que 2 JARs sur 4.
Cause : hoquet réseau masqué par l'option `-s` (silencieux) de curl.
Résolution : relancer sans `-s`, puis **toujours vérifier avec `ls -lh`** (fichier présent ET taille non nulle).

**#13 — `NameError: name 'df_json' is not defined`**
Cause : le bloc Bronze inséré **avant** le bloc créant `df_json`.
Diagnostic : `grep -n "df_json\|df_bronze" fichier.py` révèle l'ordre réel.
Résolution : déplacer le bloc après le décodage JSON.

**#14 — URL Maven en 404 sur une version valide**
Cause : Maven structure ses chemins en `.../artefact/VERSION/artefact-VERSION.jar` — **la version apparaît deux fois**. Seul le nom de fichier avait été corrigé.
Résolution : remplacer la version aux deux emplacements.

### Airflow

**#15 — Conteneurs Airflow en boucle de redémarrage (`Restarting (1)`)**
Symptôme : après ajout de `_PIP_ADDITIONAL_REQUIREMENTS`, webserver et scheduler redémarrent en boucle. Les logs ne montrent que les avertissements pip, sans erreur explicite.
Cause : `_PIP_ADDITIONAL_REQUIREMENTS` réinstalle les paquets **à chaque démarrage** — Airflow le signale lui-même : *« Adding requirements at container startup is fragile »*.
Résolution : supprimer cette variable et **monter le binaire `docker` de la VM** (`/usr/bin/docker:/usr/bin/docker:ro`). Le DAG utilise alors un simple `BashOperator` appelant `docker exec`, sans aucune dépendance Python supplémentaire.
→ **Quand une solution demande d'installer des paquets au runtime, chercher une alternative sans dépendance.**

**#16 — Tâche bloquée en `queued` indéfiniment**
Symptôme : `verifier_kafka` réussit, `lancer_spark` reste en file d'attente plusieurs minutes.
Cause : le DAG était **en pause** (toggle gris). Un DAG en pause n'obtient plus de nouveaux slots d'exécution, même si un run est déjà en cours.
Diagnostic : l'Audit Log affiche l'événement `paused` avec `{"is_paused": true}`.
Résolution : activer le toggle, ou `airflow dags unpause pipeline_banque`.

### Environnement

**#8 — Confusion VM / conteneur**
Symptômes : `docker: command not found` puis `spark-submit: command not found`.
Causes : (a) `docker exec` lancé alors qu'on est **déjà dans** un conteneur ; (b) `spark-submit` absent du PATH de l'image officielle.
Résolutions :
- Lire le **prompt** : `root@dev-dcika:` = VM · `root@afa07f72eb8c:` (ID hexadécimal) = conteneur.
- Localiser un binaire : `find / -name "spark-submit" -type f 2>/dev/null`.

**#9 — `sed` ne retourne rien après `cat -n`**
Cause : `cat -n` ajoute les numéros **en début de ligne**, l'ancre `^` du motif ne correspond plus.
Résolution : placer `cat -n` **après** le `sed`.
→ Dans un pipeline `|`, toujours réfléchir à ce que la commande de gauche produit réellement en entrée.

---

## 14. Aide-mémoire des commandes

```bash
# ── Infrastructure ─────────────────────────────────────────
docker compose up -d                     # tout démarrer
docker compose ps                        # état des services
docker compose logs -f <service>          # suivre les logs
docker compose logs --tail 40 <service>   # 40 dernières lignes
docker compose down                       # arrêter (garde les volumes)
docker compose down -v                    # arrêter + supprimer les volumes
docker compose up -d <service>            # redémarrer un seul service
docker compose config --quiet             # valider la syntaxe YAML
docker stats --no-stream                  # consommation mémoire/CPU

# ── Kafka ──────────────────────────────────────────────────
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic banque-transactions --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic banque-transactions

# ── Spark ──────────────────────────────────────────────────
./scripts/run_spark.sh                                   # lancer le job
./scripts/run_spark.sh 2>&1 | grep ">>>"                 # filtrer nos messages
./scripts/run_spark.sh 2>&1 | grep -E "Traceback|Error"  # chercher les erreurs
./scripts/run_spark.sh 2>&1 | tail -40                   # voir la fin brute
docker exec spark-master ls -lh /opt/spark-jobs/jars/    # vérifier les JARs

# ── MinIO ──────────────────────────────────────────────────
docker exec minio mc alias set local http://localhost:9000 minioadmin minioadmin123
docker exec minio mc ls --recursive local/silver/
docker exec minio mc du local/silver/

# ── PostgreSQL ─────────────────────────────────────────────
docker exec -it postgres psql -U banque_user -d banque_dw
docker exec postgres psql -U banque_user -d banque_dw -c "\dt"

# ── Débogage réseau ────────────────────────────────────────
docker exec kafka-ui ping -c 3 kafka       # tester le DNS interne
docker exec spark-master curl -sI <url>     # tester une URL depuis un conteneur

# ── Producer (sur la VM, dans le venv) ─────────────────────
source ~/pipeline-banque/venv/bin/activate
python ~/pipeline-banque/scripts/producer.py
```

---

## 15. Glossaire

| Terme | Définition |
|---|---|
| **Action (Spark)** | Opération déclenchant le calcul réel (`show`, `count`, `write`) |
| **Advertised listener** | Adresse que Kafka annonce aux clients pour le recontacter |
| **Broker** | Serveur Kafka qui stocke et distribue les messages |
| **Bronze / Silver / Gold** | Couches de qualité croissante d'un Data Lake (brut → nettoyé → agrégé) |
| **Bucket** | Espace de stockage nommé dans MinIO/S3 |
| **DAG** | Graphe orienté acyclique décrivant tâches et dépendances (Airflow) |
| **DataFrame** | Table distribuée Spark (lignes + colonnes typées) |
| **Data Lake** | Stockage de données brutes, schéma défini à la lecture |
| **Data Warehouse** | Entrepôt structuré, schéma défini à l'écriture |
| **Healthcheck** | Test périodique Docker vérifiant qu'un service répond réellement |
| **JAR** | Bibliothèque Java — ici les connecteurs Spark |
| **JDBC** | Interface Java de connexion aux bases relationnelles |
| **KRaft** | Mode Kafka sans Zookeeper, consensus géré par Kafka lui-même |
| **Listener** | Port d'écoute côté serveur Kafka |
| **Médaillon** | Architecture en couches Bronze/Silver/Gold |
| **Offset** | Position d'un message dans une partition Kafka |
| **Parquet** | Format colonne binaire compressé, standard des Data Lakes |
| **Partition (Kafka)** | Sous-division d'un topic permettant le parallélisme |
| **Partition (stockage)** | Découpage physique des données par critère (année, mois…) |
| **Producer / Consumer** | Client Kafka qui publie / qui lit des messages |
| **S3A** | Implémentation Hadoop du protocole S3, utilisée pour MinIO |
| **SparkSession** | Point d'entrée d'un job Spark |
| **spark-submit** | Commande de lancement d'un job Spark |
| **Topic** | Canal nommé Kafka |
| **Transformation lazy** | Opération Spark empilée sans exécution immédiate (`withColumn`, `filter`) |

---

*Documentation maintenue au fil du projet.*

---

## 16. Publier le projet sur GitHub

### Fichiers de publication

| Fichier | Rôle |
|---|---|
| `.gitignore` | Exclut les secrets (`.env`), les JARs (~270 Mo), les logs Airflow, le venv |
| `.env.example` | Modèle de configuration **sans mots de passe réels** |
| `scripts/download_jars.sh` | Retélécharge les 7 connecteurs Spark (non versionnés) |
| `README.md` (racine) | Présentation courte du projet, pointe vers `docs/README.md` |

> ⚠️ **Ne jamais versionner** : le fichier `.env` (mots de passe), les `.jar` (volume), `airflow/logs/`, `venv/`. Un secret poussé sur GitHub **reste dans l'historique Git** même après suppression du fichier.

### Étape 1 — Configurer Git

```bash
sudo apt install -y git
git config --global user.name "TON_PSEUDO_GITHUB"
git config --global user.email "ton.email@example.com"
```

### Étape 2 — Mettre les fichiers en place

```bash
cd ~/pipeline-banque
mkdir -p docs

mv gitignore.txt      .gitignore
mv env.example.txt    .env.example
mv README.md          docs/README.md
mv download_jars.sh   scripts/download_jars.sh
chmod +x scripts/download_jars.sh

# Conserver le dossier des JARs dans Git bien qu'il soit vide
mkdir -p spark/jobs/jars && touch spark/jobs/jars/.gitkeep
```

Créer un `README.md` court à la racine (celui affiché sur la page GitHub) :

```bash
cat > README.md << 'EOF'
# Pipeline de Données Bancaires

Pipeline Big Data complet : **Kafka → Spark → MinIO (Data Lake) → PostgreSQL**, orchestré par **Airflow**.

Ingestion temps réel, nettoyage distribué de données volontairement « sales »,
architecture Médaillon (Bronze/Silver/Gold) et Data Warehouse analytique.

📖 **[Documentation complète →](docs/README.md)**

## Stack
Apache Kafka 3.7 · Apache Spark 3.5.3 · MinIO · PostgreSQL 15 · Apache Airflow 2.9 · Docker Compose

## Démarrage rapide
```bash
cp .env.example .env          # puis adapter les mots de passe
docker compose up postgres -d && sleep 20
docker compose run --rm airflow-init
docker compose up -d
./scripts/download_jars.sh    # télécharge les connecteurs Spark
```

---
*Projet réalisé par DAISS — 2026*
EOF
```

### Étape 3 — Vérifier avant de publier (étape critique)

```bash
git init
git add .

# Contrôle : aucun secret ni JAR ne doit partir
git status --short | grep -E "\.env$|\.jar$" \
  && echo "PROBLEME — secrets ou JARs detectes" \
  || echo "OK — aucun secret ni JAR"

# Liste des fichiers à publier
git status --short

# Poids du dépôt
du -sh --exclude=.git --exclude=venv --exclude=airflow/logs --exclude=spark/jobs/jars .
```

### Étape 4 — Premier commit

```bash
git commit -m "Pipeline Big Data bancaire : Kafka, Spark, MinIO, PostgreSQL, Airflow"
git branch -M main
```

### Étape 5 — Créer le dépôt sur GitHub

Sur `github.com` → **New repository** :
- Nom : `pipeline-banque-bigdata`
- Visibilité : Public ou Private
- **Ne cocher aucune option** (pas de README, pas de .gitignore, pas de licence) — ils existent déjà en local

> Créer le dépôt via l'interface web est plus simple que le CLI `gh`, qui nécessite installation et authentification supplémentaires.

### Étape 6 — Pousser

```bash
git remote add origin https://github.com/TON_PSEUDO/pipeline-banque-bigdata.git
git push -u origin main
```

**Authentification :** GitHub n'accepte plus les mots de passe depuis 2021. Créer un token sur `github.com/settings/tokens` → *Generate new token (classic)* → cocher la portée **`repo`** → l'utiliser comme mot de passe lors du `push`.

### Étape 7 — Mises à jour ultérieures

```bash
git add .
git commit -m "Description de la modification"
git push
```

### Reproduire le projet depuis GitHub

Quelqu'un clonant le dépôt devra :

```bash
git clone https://github.com/TON_PSEUDO/pipeline-banque-bigdata.git
cd pipeline-banque-bigdata

cp .env.example .env            # puis renseigner les mots de passe
echo "vm.max_map_count=262144" | sudo tee -a /etc/sysctl.conf && sudo sysctl -p

docker compose up postgres -d && sleep 20
docker compose run --rm airflow-init
docker compose up -d && sleep 45

./scripts/download_jars.sh      # les JARs ne sont pas dans Git

docker exec kafka /opt/kafka/bin/kafka-topics.sh --create \
  --topic banque-transactions --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092

python3 -m venv venv && source venv/bin/activate
pip install kafka-python pandas
python scripts/producer.py
./scripts/run_spark.sh
```

### Suggestions pour valoriser le dépôt

- **Topics GitHub** (bouton ⚙️ à droite du titre) : `big-data`, `apache-spark`, `apache-kafka`, `airflow`, `data-engineering`, `docker`, `minio`, `etl`, `data-pipeline`
- **Description** : « Pipeline Big Data de bout en bout — Kafka, Spark, MinIO, PostgreSQL, Airflow »
- **Captures d'écran** dans `docs/images/` : graphe Airflow, console MinIO, tables PostgreSQL — un dépôt illustré retient bien mieux l'attention en entretien
