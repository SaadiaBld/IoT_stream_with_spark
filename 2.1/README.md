Le contenu du dossier 2.1 est spécifiquement conçu pour répondre à chaque point de l'exercice. Le script principal pour cela est
  stream_spark_only.py, orchestré par main.py.


   * `load_json.py` initialise la lecture du flux JSON.
   * `stream_spark_only.py` contient les transformations et l'écriture vers Delta.
   * `main.py` exécute le pipeline.
   * `Dockerfile` et `requirements.txt` créent un environnement reproductible pour exécuter le code.

  Comment le lancer en local ?

  **Étape 1 : Construire l'image Docker

  Placez-vous à l'intérieur du dossier 2.1. La présence du Dockerfile indique que vous devez construire une image Docker. Exécutez la commande suivante :



docker build -t exo-2.1 .

   * docker build: La commande pour construire une image.
   * -t exo-2.1: Donne un nom (un "tag") à votre image pour la retrouver facilement. Je l'ai nommée exo-2.1.
   * .: Indique que le contexte de la construction est le répertoire courant (le dossier 2.1). Docker y cherchera le Dockerfile.

  **Étape 2 : Lancer le conteneur (et donc le script Spark)


  Une fois l'image construite, vous pouvez la lancer. Le Dockerfile contient une instruction CMD qui s'exécutera automatiquement au démarrage du conteneur.


   1 CMD ["spark-submit", "/app/src/2.1/stream_spark_only.py"]



  Cela signifie que dès que le conteneur démarre, il lance spark-submit avec votre script. Cependant, votre script a besoin d'accéder au dossier data qui se
  trouve à la racine du projet. Vous devez donc "monter" ce dossier dans le conteneur au moment du lancement.

  La commande de lancement est :



docker run --rm --user root -v "$(pwd)/../data:/app/data" exo-2.1

Avec cette commande, l'application Spark s'exécutera en tant que root à l'intérieur du conteneur et aura les droits nécessaires pour créer les répertoires de checkpoint et de destination dans le volume que vous avez monté.


   * docker run: La commande pour démarrer un conteneur à partir d'une image.
   * --rm: (Optionnel mais recommandé) Supprime le conteneur une fois qu'il s'arrête. C'est pratique pour ne pas accumuler de conteneurs inutilisés.
   * -v "$(pwd)/../data:/app/data": C'est la partie la plus importante.
       * -v est l'option pour monter un volume.
       * "$(pwd)/../data" représente le chemin absolu vers le dossier data qui est au niveau parent de votre dossier 2.1.
       * :/app/data indique que ce dossier data sera mappé à l'intérieur du conteneur à l'emplacement /app/data. C'est exactement là que vos scripts
         s'attendent à trouver les checkpoints et à écrire les données.
   * exo-2.1: Le nom de l'image que vous voulez lancer.

  En résumé, la procédure est simple :


   1. Allez dans le dossier 2.1.
   2. Construisez l'image : docker build -t exo-2.1 .
   3. Lancez le conteneur en montant le volume de données : docker run --rm -v "$(pwd)/../data:/app/data" exo-2.1
    Votre pipeline de streaming va alors démarrer. Vous pouvez l'arreter à tout moment ou attendre qu'il se termine pour l'étape 4.
   4. Vérifiez la table créée: 

                docker run -it --rm --user root \
                -v "$(pwd)/../data:/app/data" \
                exo-2.1 pyspark \
                --packages io.delta:delta-spark_2.12:3.2.0 \
                --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
                --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"


Ensuite pour voir ce que contient la table, on lit le df :
df = spark.read.format("delta").load("/app/data/bronze/sensor_data")
df.show()

#RAPPEL: 
        /app/data/bronze/sensor_data est le stockage physique des données sur le disque: c'est l'ensemble des fichiers Parquet et du journal de transactions (_delta_log) qui garantit la fiabilité, les versions, etc. C'est votre source de vérité, elle est persistante.