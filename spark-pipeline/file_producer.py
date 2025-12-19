# Script qui va lire chaque fichier json ligne par ligne  pour envoyer chaque ligne comme un message au topic iot-sensor-data
import os
import json
import time
from kafka import KafkaProducer

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'
KAFKA_TOPIC = 'iot-sensor-data'
INPUT_DIRECTORY = 'data/input/sensor_data'
DELAY_BETWEEN_MESSAGES = 0.1  # délai entre l'envoi de chaque message (en secondes)

# --- Initialisation du Producteur Kafka ---
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
except Exception as e:
    print(f"Erreur: Impossible de se connecter à Kafka. Assurez-vous que le conteneur est bien démarré. Détails: {e}")
    exit()


def find_json_files(directory):
    """Trouve tous les fichiers .json dans un répertoire donné."""
    if not os.path.isdir(directory):
        print(f"Erreur: Le répertoire d'entrée '{directory}' n'existe pas.")
        return []
    
    json_files = []
    for filename in os.listdir(directory):
        if filename.lower().endswith('.json'):
            json_files.append(os.path.join(directory, filename))
    return json_files

def run_producer():
    """
    Lit les fichiers JSONL (ligne par ligne) du répertoire d'entrée et envoie chaque ligne à Kafka.
    """
    print(f"Démarrage du producteur de fichiers (mode JSONL) depuis le dossier: {INPUT_DIRECTORY}")
    
    json_files = find_json_files(INPUT_DIRECTORY)
    
    if not json_files:
        print("Aucun fichier .json trouvé. Le producteur n'a rien à envoyer.")
        return

    print(f"{len(json_files)} fichier(s) JSON trouvé(s). Début de l'envoi...")
    total_messages_sent = 0

    try:
        for file_path in json_files:
            print(f"\nTraitement du fichier: {os.path.basename(file_path)}")
            with open(file_path, 'r', encoding='utf-8') as f:
                for line_num, line in enumerate(f, 1):
                    # Ignorer les lignes vides
                    if not line.strip():
                        continue
                    
                    try:
                        # Chaque ligne est un objet JSON
                        data = json.loads(line)
                        
                        # Envoi du message à Kafka
                        producer.send(KAFKA_TOPIC, value=data)
                        total_messages_sent += 1
                        
                        # Affichage progressif pour ne pas surcharger le terminal
                        if total_messages_sent % 100 == 0:
                            print(f"  ... {total_messages_sent} messages envoyés ...")

                        time.sleep(DELAY_BETWEEN_MESSAGES)

                    except json.JSONDecodeError:
                        print(f"  -> Erreur de décodage JSON dans {os.path.basename(file_path)} à la ligne {line_num}. Ligne ignorée.")
                    except Exception as e:
                        print(f"  -> Une erreur est survenue: {e}")

        producer.flush()
        print(f"\nTraitement terminé. Total de {total_messages_sent} messages envoyés à Kafka.")

    except KeyboardInterrupt:
        print("\nArrêt manuel du producteur.")
    finally:
        print("Fermeture du producteur Kafka.")
        producer.close()


if __name__ == "__main__":
    run_producer()