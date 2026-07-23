import pandas as pd          # pour lire le fichier CSV
import json                  # pour convertir chaque ligne en format JSON
import time                  # pour faire des pauses entre les envois
from kafka import KafkaProducer   # le client Kafka

producer = KafkaProducer(
    bootstrap_servers='localhost:9094',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


# Lire le CSV — on garde tout en texte (dtype=str) pour préserver les données brutes
df = pd.read_csv(
    '/root/pipeline-banque/data/transactions_banque_brutes.csv',
    dtype=str,
    keep_default_na=False
)

print(f"Fichier chargé : {len(df)} transactions à envoyer")


# Parcourir chaque ligne et l'envoyer dans Kafka
for index, ligne in df.iterrows():
    message = ligne.to_dict()   # convertir la ligne en dictionnaire Python

    # Envoyer le message dans le topic
    producer.send('banque-transactions', value=message)

    # Afficher pour suivre en direct
    print(f"[{index+1}/{len(df)}] Envoyé : {message['id_transaction']} - {message['montant']}")

    time.sleep(0.05)   # petite pause de 50ms pour simuler un flux réel


# Vider le buffer et fermer proprement
producer.flush()
producer.close()
print("Tous les messages ont été envoyés. Producer fermé.")
