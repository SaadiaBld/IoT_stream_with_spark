# Utiliser l'image officielle Apache Spark avec Python pré-installé
FROM apache/spark:3.5.1-python3

# L'image de base utilise un utilisateur non-root 'spark'.
# On passe en root temporairement pour installer les dépendances.
USER root

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . /app/src/2.1

# Créer le dossier du cache Ivy et s'assurer que l'utilisateur spark est propriétaire // Ivy est utilisé par Spark pour gérer les dépendances ainsi que les packages
RUN mkdir -p /home/spark/.ivy2 && \
    chown -R spark:spark /home/spark && \
    chown -R spark:spark /app

# On repasse à l'utilisateur 'spark' pour l'exécution (bonne pratique de sécurité)
USER spark

CMD ["spark-submit", "--packages", "io.delta:delta-spark_2.12:3.2.0", "/app/src/2.1/stream_spark_only.py"]