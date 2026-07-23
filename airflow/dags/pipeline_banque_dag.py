from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Paramètres appliqués par défaut à toutes les tâches du DAG
default_args = {
    'owner': 'daiss',
    'depends_on_past': False,      # une exécution ne dépend pas du succès de la précédente
    'retries': 2,                  # 2 nouvelles tentatives en cas d'échec
    'retry_delay': timedelta(minutes=2),
    'email_on_failure': False,
}

with DAG(
    dag_id='pipeline_banque',
    description='Pipeline bancaire : Kafka → Spark → MinIO → PostgreSQL',
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule='0 2 * * *',          # tous les jours à 2h00 (syntaxe cron)
    catchup=False,                 # ne pas rattraper les exécutions passées
    tags=['banque', 'spark', 'kafka'],
) as dag:
	
	# ── Tâche 1 : vérifier que Kafka contient des messages ──
    verifier_kafka = BashOperator(
        task_id='verifier_kafka',
        bash_command="""
        NB=$(docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
             --bootstrap-server localhost:9092 \
             --topic banque-transactions --time -1 | cut -d: -f3)
        echo "Messages disponibles dans Kafka : $NB"
        if [ "$NB" -gt 0 ]; then
            echo "OK - le topic contient des donnees"
        else
            echo "ERREUR - topic vide"
            exit 1
        fi
        """,
    )

    # ── Tâche 2 : lancer le job Spark ───────────────────────
    lancer_spark = BashOperator(
        task_id='lancer_spark',
        bash_command="""
        JARS=/opt/spark-jobs/jars
        docker exec spark-master /opt/spark/bin/spark-submit \
          --jars $JARS/spark-sql-kafka-0-10_2.12-3.5.3.jar,$JARS/kafka-clients-3.4.1.jar,$JARS/commons-pool2-2.11.1.jar,$JARS/spark-token-provider-kafka-0-10_2.12-3.5.3.jar,$JARS/hadoop-aws-3.3.4.jar,$JARS/aws-java-sdk-bundle-1.12.262.jar,$JARS/postgresql-42.7.3.jar \
          /opt/spark-jobs/transformation.py
        """,
    )

    # ── Tâche 3 : vérifier les résultats en base ────────────
    verifier_resultats = BashOperator(
        task_id='verifier_resultats',
        bash_command="""
        echo "=== Verification des tables PostgreSQL ==="
        docker exec postgres psql -U banque_user -d banque_dw -t -c \
          "SELECT 'silver_transactions_spark : ' || COUNT(*) FROM silver_transactions_spark;"
        docker exec postgres psql -U banque_user -d banque_dw -t -c \
          "SELECT 'gold_activite_agence : ' || COUNT(*) FROM gold_activite_agence;"
        docker exec postgres psql -U banque_user -d banque_dw -t -c \
          "SELECT 'gold_profil_client : ' || COUNT(*) FROM gold_profil_client;"
        """,
    )

    # ── Dépendances : l'ordre d'exécution ───────────────────
    verifier_kafka >> lancer_spark >> verifier_resultats
