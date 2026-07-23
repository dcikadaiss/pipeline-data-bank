from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, regexp_replace, trim, upper, when, length, to_date, coalesce, year, month, quarter, date_format, initcap
from pyspark.sql.types import StructType, StructField, StringType

# Créer la session Spark — point d'entrée de tout job
spark = SparkSession.builder \
    .appName("TransformationBanque") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

# Réduire le niveau de logs pour voir clairement nos résultats
spark.sparkContext.setLogLevel("WARN")

print(">>> SparkSession créée avec succès")

# Lire TOUT le topic Kafka en mode batch (read, pas readStream)
df_kafka = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "banque-transactions") \
    .option("startingOffsets", "earliest") \
    .load()

print(f">>> Nombre de messages lus depuis Kafka : {df_kafka.count()}")


# ─── DÉCODAGE DU JSON ───────────────────────────────────────
# 1. Définir le schéma : la structure attendue de nos messages JSON
schema = StructType([
    StructField("id_transaction", StringType()),
    StructField("date_operation",  StringType()),
    StructField("num_compte",      StringType()),
    StructField("nom_client",      StringType()),
    StructField("prenom_client",   StringType()),
    StructField("type_operation",  StringType()),
    StructField("montant",         StringType()),
    StructField("devise",          StringType()),
    StructField("libelle",         StringType()),
    StructField("agence",          StringType()),
    StructField("statut",          StringType()),
])


# 2. Convertir la colonne 'value' (bytes) en texte, puis décoder le JSON
df_json = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")   # "éclater" la structure en colonnes individuelles

# 3. Afficher un aperçu pour vérifier
print(">>> Aperçu des données décodées :")
df_json.show(10, truncate=False)

print(f">>> Colonnes obtenues : {df_json.columns}")

# ─── ÉCRITURE BRONZE : DONNÉES BRUTES NON TRANSFORMÉES ──────
from pyspark.sql.functions import current_timestamp as now_ts

df_bronze = df_json.withColumn("date_ingestion", now_ts())

print(">>> Écriture BRONZE (données brutes, aucune transformation)...")
df_bronze.write.mode("overwrite").parquet("s3a://bronze/transactions")
print(f">>> ✅ {df_bronze.count()} lignes brutes archivées dans s3a://bronze/transactions")


# ─── TRANSFORMATION 1 : NETTOYAGE DES MONTANTS ──────────────

# Objectif : "3 864 546 FCFA" ou "4820193,07" → un vrai nombre décimal
df_clean = df_json.withColumn(
    "montant_propre",
    regexp_replace(col("montant"), " ", "")        # enlever les espaces
)
df_clean = df_clean.withColumn(
    "montant_propre",
    regexp_replace(col("montant_propre"), "FCFA", "")  # enlever "FCFA"
)
df_clean = df_clean.withColumn(
    "montant_propre",
    regexp_replace(col("montant_propre"), ",", ".")    # virgule → point décimal
)
# Convertir le texte nettoyé en vrai nombre (decimal)
df_clean = df_clean.withColumn(
    "montant_fcfa",
    col("montant_propre").cast("double")
)

print(">>> Aperçu après nettoyage des montants :")
df_clean.select("id_transaction", "montant", "montant_propre", "montant_fcfa").show(15, truncate=False)


# ─── TRANSFORMATION 2 : STANDARDISATION DES DATES ───────────
# coalesce() essaie chaque format et garde le premier qui fonctionne
df_clean = df_clean.withColumn(
    "date_propre",
    coalesce(
        to_date(col("date_operation"), "dd/MM/yyyy"),   # 14/12/2024
        to_date(col("date_operation"), "yyyy-MM-dd"),   # 2024-01-20
        to_date(col("date_operation"), "yyyy/MM/dd"),   # 2024/11/10
        to_date(col("date_operation"), "dd-MM-yyyy")    # 13-01-2024
    )
)

# Dériver des colonnes temporelles utiles pour l'analyse
df_clean = df_clean.withColumn("annee",    year(col("date_propre")))
df_clean = df_clean.withColumn("mois",     month(col("date_propre")))
df_clean = df_clean.withColumn("trimestre", quarter(col("date_propre")))
df_clean = df_clean.withColumn("jour_semaine", date_format(col("date_propre"), "EEEE"))

print(">>> Aperçu après standardisation des dates :")
df_clean.select("id_transaction", "date_operation", "date_propre",
                "annee", "mois", "trimestre", "jour_semaine").show(15, truncate=False)

# Vérifier qu'aucune date n'a échoué
nb_dates_nulles = df_clean.filter(col("date_propre").isNull()).count()
print(f">>> Dates non converties (doit être 0) : {nb_dates_nulles}")



# ─── TRANSFORMATION 3 : STANDARDISATION DE LA CASSE ─────────
# Uniformiser type_operation : virement/VIREMENT/Depot/DEP → majuscules propres
df_clean = df_clean.withColumn("type_op_propre", upper(trim(col("type_operation"))))

# Harmoniser les abréviations vers les libellés complets
df_clean = df_clean.withColumn(
    "type_op_propre",
    when(col("type_op_propre").startswith("VIR"), "VIREMENT")
    .when(col("type_op_propre").startswith("DEP"), "DEPOT")
    .when(col("type_op_propre").startswith("RET"), "RETRAIT")
    .when(col("type_op_propre").startswith("PAI"), "PAIEMENT")
    .when(col("type_op_propre").startswith("PAY"), "PAIEMENT")
    .otherwise(col("type_op_propre"))
)

# Devise : Xof/xof/XOF → XOF
df_clean = df_clean.withColumn("devise_propre", upper(trim(col("devise"))))

# Agence : yopougon/ABOBO/Plateau → Yopougon/Abobo/Plateau (initiale majuscule)
df_clean = df_clean.withColumn("agence_propre", initcap(trim(col("agence"))))

# Noms : nom en MAJUSCULES, prénom en Initiale-majuscule
df_clean = df_clean.withColumn("nom_propre",    upper(trim(col("nom_client"))))
df_clean = df_clean.withColumn("prenom_propre", initcap(trim(col("prenom_client"))))

print(">>> Valeurs distinctes de type_operation APRÈS nettoyage :")
df_clean.select("type_op_propre").distinct().show(20, truncate=False)

print(">>> Valeurs distinctes de devise APRÈS nettoyage :")
df_clean.select("devise_propre").distinct().show(10, truncate=False)

print(">>> Valeurs distinctes d'agence APRÈS nettoyage :")
df_clean.select("agence_propre").distinct().show(20, truncate=False)



# ─── TRANSFORMATION 4 : VALEURS MANQUANTES ──────────────────
# Une chaîne vide "" n'est PAS un NULL pour Spark : on convertit
def vide_vers_null(nom_colonne):
    return when(trim(col(nom_colonne)) == "", None).otherwise(col(nom_colonne))

df_clean = df_clean.withColumn("devise_propre", vide_vers_null("devise_propre"))
df_clean = df_clean.withColumn("agence_propre", vide_vers_null("agence_propre"))
df_clean = df_clean.withColumn("nom_propre",    vide_vers_null("nom_propre"))
df_clean = df_clean.withColumn("libelle_propre", vide_vers_null("libelle"))

# Corriger initcap sur les noms composés : "Port-bouet" → "Port-Bouet"
df_clean = df_clean.withColumn(
    "agence_propre",
    when(col("agence_propre") == "Port-bouet", "Port-Bouet")
    .otherwise(col("agence_propre"))
)

# Remplacer les manquants par des valeurs métier explicites
df_clean = df_clean.fillna({
    "devise_propre":  "XOF",              # devise par défaut en Côte d'Ivoire
    "agence_propre":  "AGENCE_INCONNUE",
    "nom_propre":     "CLIENT_INCONNU",
    "libelle_propre": "SANS LIBELLE"
})

print(">>> Contrôle final — type_operation :")
df_clean.select("type_op_propre").distinct().show(10, truncate=False)

print(">>> Contrôle final — devise :")
df_clean.select("devise_propre").distinct().show(10, truncate=False)

print(">>> Contrôle final — agence :")
df_clean.select("agence_propre").distinct().show(20, truncate=False)



# ─── TRANSFORMATION 5 : SUPPRESSION DES DOUBLONS ────────────
nb_avant = df_clean.count()
print(f">>> Lignes AVANT dédoublonnage : {nb_avant}")

# Identifier les ids qui apparaissent plus d'une fois
from pyspark.sql.functions import count as spark_count
doublons = (df_clean.groupBy("id_transaction")
                    .agg(spark_count("*").alias("nb"))
                    .filter(col("nb") > 1))
print(f">>> Nombre d'id_transaction dupliqués : {doublons.count()}")
print(">>> Exemples de doublons :")
doublons.orderBy(col("nb").desc()).show(10, truncate=False)

# Supprimer : on garde une seule ligne par id_transaction
df_clean = df_clean.dropDuplicates(["id_transaction"])

nb_apres = df_clean.count()
print(f">>> Lignes APRÈS dédoublonnage : {nb_apres}")
print(f">>> Doublons supprimés : {nb_avant - nb_apres}")



# ─── TRANSFORMATION 6 : COLONNES DÉRIVÉES MÉTIER ────────────
from pyspark.sql.functions import concat_ws, lit, current_timestamp

# Nom complet du client
df_clean = df_clean.withColumn(
    "nom_complet",
    concat_ws(" ", col("nom_propre"), col("prenom_propre"))
)

# Catégoriser les montants (utile pour la détection de fraude)
df_clean = df_clean.withColumn(
    "categorie_montant",
    when(col("montant_fcfa").isNull(), "INDETERMINE")
    .when(col("montant_fcfa") < 100000,   "PETITE")
    .when(col("montant_fcfa") < 1000000,  "MOYENNE")
    .when(col("montant_fcfa") < 5000000,  "GRANDE")
    .otherwise("TRES_GRANDE")
)

# Marquer les transactions à surveiller (montant > 5M FCFA)
df_clean = df_clean.withColumn(
    "alerte_montant",
    when(col("montant_fcfa") > 5000000, True).otherwise(False)
)

# Horodatage du traitement (traçabilité — bonne pratique)
df_clean = df_clean.withColumn("date_traitement", current_timestamp())

print(">>> Répartition par catégorie de montant :")
df_clean.groupBy("categorie_montant").count().orderBy("count", ascending=False).show()

print(">>> Nombre de transactions en alerte :")
df_clean.filter(col("alerte_montant") == True).count()
print(f">>> Transactions > 5M FCFA : {df_clean.filter(col('alerte_montant')).count()}")

print(">>> Aperçu final des données Silver :")
df_clean.select("id_transaction", "date_propre", "nom_complet", "type_op_propre",
                "montant_fcfa", "categorie_montant", "agence_propre", "alerte_montant") \
        .show(15, truncate=False)


# ─── ÉCRITURE DANS MINIO — COUCHE SILVER ────────────────────
# Sélectionner et renommer les colonnes finales (schéma propre)
df_silver = df_clean.select(
    col("id_transaction"),
    col("date_propre").alias("date_operation"),
    col("annee"), col("mois"), col("trimestre"), col("jour_semaine"),
    col("num_compte"),
    col("nom_propre").alias("nom_client"),
    col("prenom_propre").alias("prenom_client"),
    col("nom_complet"),
    col("type_op_propre").alias("type_operation"),
    col("montant_fcfa"),
    col("devise_propre").alias("devise"),
    col("categorie_montant"),
    col("alerte_montant"),
    col("libelle_propre").alias("libelle"),
    col("agence_propre").alias("agence"),
    col("statut"),
    col("date_traitement")
)

print(">>> Schéma final Silver :")
df_silver.printSchema()

print(">>> Écriture dans MinIO (bucket silver)...")
df_silver.write \
    .mode("overwrite") \
    .partitionBy("annee", "mois") \
    .parquet("s3a://silver/transactions")

print(f">>> ✅ {df_silver.count()} lignes écrites dans s3a://silver/transactions")



# ─── COUCHE GOLD : AGRÉGATIONS MÉTIER ───────────────────────
from pyspark.sql.functions import sum as spark_sum, avg, max as spark_max, countDistinct, round as spark_round

print(">>> Construction de la couche GOLD...")

# ── GOLD 1 : Activité par agence et par mois ────────────────
gold_agence = (
    df_silver.groupBy("agence", "annee", "mois")
    .agg(
        spark_count("*").alias("nb_transactions"),
        spark_round(spark_sum("montant_fcfa"), 2).cast("decimal(18,2)").alias("montant_total"),
        spark_round(avg("montant_fcfa"), 2).cast("decimal(18,2)").alias("montant_moyen"),
        countDistinct("num_compte").alias("nb_clients_actifs"),
        spark_sum(when(col("alerte_montant"), 1).otherwise(0)).alias("nb_alertes")
    )
    .orderBy(col("montant_total").desc())
)

print(">>> GOLD 1 — Top 10 agences par montant total :")
gold_agence.show(10, truncate=False)

gold_agence.write.mode("overwrite").parquet("s3a://gold/activite_par_agence")

# ── GOLD 2 : Profil par client ──────────────────────────────
gold_client = (
    df_silver.groupBy("num_compte", "nom_complet")
    .agg(
        spark_count("*").alias("nb_transactions"),
        spark_round(spark_sum("montant_fcfa"), 2).cast("decimal(18,2)").alias("montant_total"),
        spark_max("date_operation").alias("derniere_operation"),
        spark_sum(when(col("alerte_montant"), 1).otherwise(0)).alias("nb_alertes")
    )
    .orderBy(col("montant_total").desc())
)

print(">>> GOLD 2 — Top 10 clients par volume :")
gold_client.show(10, truncate=False)

gold_client.write.mode("overwrite").parquet("s3a://gold/profil_client")

# ── GOLD 3 : Synthèse par type d'opération ──────────────────
gold_type = (
    df_silver.groupBy("type_operation", "annee", "mois")
    .agg(
        spark_count("*").alias("nb_transactions"),
        spark_round(spark_sum("montant_fcfa"), 2).cast("decimal(18,2)").alias("montant_total"),
    )
    .orderBy("annee", "mois", "type_operation")
)

print(">>> GOLD 3 — Synthèse par type d'opération :")
gold_type.show(12, truncate=False)

gold_type.write.mode("overwrite").parquet("s3a://gold/synthese_par_type")

print(">>> ✅ Couche GOLD écrite dans MinIO")


# ─── CHARGEMENT DANS POSTGRESQL (DATA WAREHOUSE) ────────────
url_pg = "jdbc:postgresql://postgres:5432/banque_dw"
props_pg = {
    "user": "banque_user",
    "password": "banque_pass123",
    "driver": "org.postgresql.Driver"
}

print(">>> Chargement dans PostgreSQL...")

df_silver.write.jdbc(url_pg, "silver_transactions_spark", mode="overwrite", properties=props_pg)
print(f">>> ✅ silver_transactions_spark : {df_silver.count()} lignes")

gold_agence.write.jdbc(url_pg, "gold_activite_agence", mode="overwrite", properties=props_pg)
print(f">>> ✅ gold_activite_agence : {gold_agence.count()} lignes")

gold_client.write.jdbc(url_pg, "gold_profil_client", mode="overwrite", properties=props_pg)
print(f">>> ✅ gold_profil_client : {gold_client.count()} lignes")

gold_type.write.jdbc(url_pg, "gold_synthese_type", mode="overwrite", properties=props_pg)
print(f">>> ✅ gold_synthese_type : {gold_type.count()} lignes")

print(">>> 🎉 PIPELINE COMPLET TERMINÉ : Kafka → Bronze → Silver → Gold → PostgreSQL")
