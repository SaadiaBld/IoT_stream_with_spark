🧩 Partie 2 – Mise en pratique
2.1 Pipeline de streaming simple (JSON → Delta Lake – Bronze)

🎯 Objectif pédagogique
Mettre en place un pipeline de streaming minimal mais correct, en utilisant Spark Structured Streaming, avec :

* une source fichier JSON

* des transformations simples

* une écriture Delta Lake

* une tolérance aux pannes (checkpoint)

1/ Les données IoT étant fournies sous forme d’archive ZIP, celles-ci ont été décompressées en amont afin de disposer de fichiers JSON exploitables par Spark Structured Streaming.

2/ On explore les fichiers sources pour identifier le schéma: 

timestamp → timestamp
device_id → string
building → string
floor → integer
type → string
value → double
unit → string

3/ Créér le pipeline Spark qui lit les fichiers JSON depuis le dossier data/input/sensor_data et les transforme en un DataFrame streaming. Ce df sera prêt pour être nettoyé, filtré et écrit dans une table Delta Bronze qui servira de source fiable pour les étapes suivantes.

NB: Bien que l’ensemble des fichiers JSON soit déjà disponible dans le dossier d’entrée, l’ingestion est réalisée via Spark Structured Streaming. Le moteur traite les fichiers de manière incrémentale sous forme de micro-batches, chaque fichier étant consommé une seule fois. L’option **maxFilesPerTrigger** permet de contrôler le nombre de fichiers traités par batch afin de simuler un flux de données. L’état d’avancement est persisté via un checkpoint, garantissant la tolérance aux pannes et l’absence de retraitement.

4/ Lancer le stream (docker ou sur la machine)
NB : Voici un résumé des versions utilisées dans l'environnement Docker :
   * Python : 3.8.10
   * Scala : 2.12.18
   * Java : 11.0.22
   * Spark : 3.5.1
   * Spark Structured Streaming : 3.5.1 (car c'est un module de Spark)
   * Paquet Delta Lake : io.delta:delta-spark_2.12:3.1.0

BUGS rencontrés ici:
* PySpark doit matcher exactement la version de Spark utilisée par spark-submit.
* Delta Lake dépend de Scala ET Spark d'où l'erreur: 
        ClassNotFoundException: io.delta.sql.DeltaSparkSessionExtension
        Failed to find data source: delta

  La version qui a marché = io.delta:delta-core_2.12:2.2.0
* delta-spark (pip) != delta-core (jar)
        --> intsaller le package python ne suffit pas, il faut le jar coté JVM (java virtual machine) --> quand on lance spark, c'est la JVM qui fait tout le travail lourd (PySpark parle à la JVM et fait ainsi le lien entre le script Python et la JVM)
        --> pour executer le main.py, on déclare le package utilisé dans le terminal: spark-submit --packages io.delta:delta-core_2.12:2.2.0