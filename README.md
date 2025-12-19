# Projet de Traitement de Données en Streaming avec Spark, Kafka et Delta Lake

## 1. Description Générale

Ce projet met en œuvre un pipeline de traitement de données en temps réel (streaming) simulant un cas d'usage IoT (Internet of Things). Des données de capteurs sont générées, envoyées à travers un système de messagerie, puis traitées et stockées en utilisant une architecture Medallion (Bronze, Silver).

L'objectif est de démontrer l'intégration de plusieurs technologies de Big Data pour construire un pipeline robuste, scalable et tolérant aux pannes.

## 2. Architecture

Le flux de données suit les étapes suivantes :

1.  **Production de Données** : Un script Python (`spark-pipeline/file_producer.py`) simule des capteurs IoT. Il lit des fichiers JSON locaux et publie chaque ligne comme un message dans un topic Apache Kafka.

2.  **Ingestion (Messaging Queue)** : Apache Kafka est utilisé comme un bus de messages pour découpler les producteurs des consommateurs. Il reçoit les données des capteurs en temps réel et les met à disposition pour le traitement.

3.  **Traitement en Streaming (Bronze)** : Une application Spark Structured Streaming (`spark-pipeline/stream.py`) se connecte au topic Kafka. Elle lit les données brutes (en format JSON string) et les écrit dans une table Delta (format Parquet) dans la couche **Bronze**. Cette couche contient les données brutes, non modifiées, pour archivage et rejeu potentiel.

4.  **Transformation et Nettoyage (Silver)** : Un second stream Spark lit les nouvelles données arrivant dans la table Bronze. Il effectue les opérations suivantes :
    *   Parsing du JSON pour extraire les champs (device_id, temperature, location, etc.).
    *   Conversion des types de données (ex: string en timestamp).
    *   Nettoyage ou enrichissement simple.
    *   Écriture des données transformées dans une table Delta dans la couche **Silver**. Cette couche représente une version nettoyée et structurée des données, prête pour l'analyse.

5.  **Optimisation** : Un job Spark (`jobs/optimize_delta_table.py`) peut être lancé périodiquement pour optimiser les tables Delta, en compactant les petits fichiers et en améliorant les performances des requêtes.

## 3. Technologies Utilisées

*   **Apache Spark**: Moteur de traitement distribué pour le traitement des données à grande échelle.
*   **Spark Structured Streaming**: Module de Spark pour le traitement de flux de données en temps réel.
*   **Apache Kafka**: Plateforme de streaming d'événements distribuée.
*   **Delta Lake**: Couche de stockage open-source qui apporte des transactions ACID et une gestion de données fiable au-dessus de data lakes (HDFS, S3, etc.).
*   **Docker & Docker Compose**: Pour conteneuriser l'application et orchestrer les différents services (Spark, Kafka).
*   **Python**: Langage principal pour les scripts de production et de traitement Spark.

## 4. Structure du Projet

```
.
├── data/                  # Données persistantes (tables Delta, checkpoints)
│   ├── bronze/            # Table Delta pour les données brutes
│   ├── silver/            # Table Delta pour les données nettoyées
│   └── checkpoints/       # Checkpoints pour la tolérance aux pannes des streams
├── docker-compose.yml     # Fichier d'orchestration des services
├── Dockerfile             # Dockerfile pour l'image Spark
├── jobs/                  # Jobs Spark ponctuels (ex: optimisation)
│   └── optimize_delta_table.py
├── spark-pipeline/        # Scripts principaux du pipeline
│   ├── file_producer.py   # Simule l'envoi de données à Kafka
│   ├── stream.py          # Application Spark Structured Streaming (Bronze + Silver)
│   └── read_silver_table.py # Utilitaire pour lire et afficher la table Silver
└── requirements.txt       # Dépendances Python
```

## 5. Prérequis

*   [Docker](https://www.docker.com/get-started)
*   [Docker Compose](https://docs.docker.com/compose/install/)

## 6. Installation et Lancement

1.  **Construire et démarrer les services**

    Ouvrez un terminal à la racine du projet et lancez la commande suivante. Cela va construire l'image Docker pour Spark et démarrer les conteneurs Kafka et Spark en arrière-plan.

    ```bash
    docker-compose up --build -d
    ```

2.  **Lancer le producteur de données**

    Pour commencer à envoyer des données de capteurs simulées vers Kafka, exécutez le script `file_producer.py` à l'intérieur du conteneur Spark.

    ```bash
    docker-compose exec spark-master python /app/spark-pipeline/file_producer.py
    ```
    Ce script enverra des messages en continu. Vous pouvez l'arrêter avec `Ctrl+C`.

3.  **Lancer le pipeline de streaming Spark**

    Dans un autre terminal, soumettez l'application Spark Structured Streaming. Cette commande inclut les packages nécessaires pour Kafka et Delta Lake.

    ```bash
    docker-compose exec spark-master spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,io.delta:delta-core_2.12:2.4.0 \
      /app/spark-pipeline/stream.py
    ```
    L'application va tourner en continu, traitant les données au fur et à mesure qu'elles arrivent dans Kafka.

4.  **Vérifier les résultats**

    Pendant que le stream tourne, vous pouvez vérifier le contenu de la table Silver en exécutant le script `read_silver_table.py`.

    ```bash
    docker-compose exec spark-master spark-submit /app/spark-pipeline/read_silver_table.py
    ```
    Cela affichera les 10 dernières lignes de la table Delta Silver, vous permettant de voir les données traitées.

5.  **(Optionnel) Lancer le job d'optimisation**

    Pour optimiser la table Silver (utile après un certain temps de fonctionnement), vous pouvez lancer ce job :

    ```bash
    docker-compose exec spark-master spark-submit \
      --packages io.delta:delta-core_2.12:2.4.0 \
      /app/jobs/optimize_delta_table.py
    ```

## 7. Comment Arrêter

Pour arrêter tous les conteneurs et supprimer les réseaux créés, utilisez la commande :

```bash
docker-compose down
```
*Note : Les données dans le répertoire `data/` persisteront, vous permettant de relancer le projet sans perdre votre état.*

## 8. Axes d'Amélioration

*   **Couche Gold**: Ajouter une troisième étape de streaming pour agréger les données de la couche Silver en indicateurs métiers (KPIs), par exemple la température moyenne par localisation.
*   **Monitoring**: Intégrer des outils comme Prometheus et Grafana pour monitorer la latence du stream, le nombre de messages traités, et la santé des services Spark/Kafka.
*   **Tests**: Ajouter des tests unitaires et d'intégration pour valider la logique de transformation et la robustesse du pipeline.
*   **CI/CD**: Mettre en place un pipeline de CI/CD (ex: GitHub Actions) pour automatiser les tests et le déploiement des images Docker.
*   **Gestion des Schémas**: Utiliser un Schema Registry (comme celui de Confluent) pour gérer l'évolution des schémas de données entre Kafka et Spark.
