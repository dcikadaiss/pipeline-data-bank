#!/bin/bash
# ─────────────────────────────────────────────────────────────
#  Téléchargement des connecteurs Spark (JARs)
#  Les JARs ne sont pas versionnés dans Git (trop volumineux).
#  Exécuter ce script après le premier `docker compose up`.
# ─────────────────────────────────────────────────────────────

set -e   # arrêter en cas d'erreur

JARS_DIR=/opt/spark-jobs/jars
MAVEN=https://repo1.maven.org/maven2

echo "=== Création du dossier des JARs ==="
docker exec spark-master mkdir -p $JARS_DIR

telecharger() {
    local nom=$1
    local url=$2
    echo "→ $nom"
    docker exec spark-master curl -L -o "$JARS_DIR/$nom" "$url"
}

echo ""
echo "=== Connecteurs Kafka ==="
telecharger "spark-sql-kafka-0-10_2.12-3.5.3.jar" \
    "$MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar"

telecharger "kafka-clients-3.4.1.jar" \
    "$MAVEN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"

telecharger "commons-pool2-2.11.1.jar" \
    "$MAVEN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"

telecharger "spark-token-provider-kafka-0-10_2.12-3.5.3.jar" \
    "$MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar"

echo ""
echo "=== Connecteurs S3A (MinIO) — ~270 Mo, soyez patient ==="
telecharger "hadoop-aws-3.3.4.jar" \
    "$MAVEN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"

telecharger "aws-java-sdk-bundle-1.12.262.jar" \
    "$MAVEN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"

echo ""
echo "=== Driver JDBC PostgreSQL ==="
telecharger "postgresql-42.7.3.jar" \
    "$MAVEN/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"

echo ""
echo "=== Vérification (7 JARs attendus, tailles non nulles) ==="
docker exec spark-master ls -lh $JARS_DIR

NB=$(docker exec spark-master sh -c "ls $JARS_DIR/*.jar | wc -l")
if [ "$NB" -eq 7 ]; then
    echo ""
    echo "✅ Les 7 JARs sont présents."
else
    echo ""
    echo "⚠️  $NB JAR(s) trouvé(s) sur 7 — relancer le script."
    exit 1
fi
