# Pipeline de streaming JSON vers Delta Lake (Bronze)

## 🎯 Objectif pédagogique

L’objectif de ce projet est de **mettre en place une première pipeline de streaming simple** en utilisant **Apache Spark Structured Streaming** et **Delta Lake**.

Le pipeline a pour but de :

1. Lire un flux de données JSON (ex. mesures de capteurs IoT).

2. Appliquer des transformations basiques : nettoyage, filtrage des valeurs invalides, suppression des doublons, projection des colonnes utiles.

3. Écrire les données dans une table Delta (couche Bronze).

4. Assurer la tolérance aux pannes grâce à un checkpoint Spark.

Ce pipeline correspond à la **couche Bronze** d’une architecture de type **Medallion (Bronze / Silver / Gold)**.

---

## 🧱 Architecture générale

Fichiers JSON (IoT)
↓
Spark Structured Streaming
↓
Nettoyage / Filtrage / Projection
↓
Delta Lake (Bronze)
↓
Checkpoint (tolérance aux pannes)


Les données utilisées sont des **mesures de capteurs IoT** (`sensor_data`) contenant :
- un timestamp d’événement,
- un identifiant de device,
- une localisation (bâtiment, étage),
- une mesure numérique (température, humidité, etc.).

---


---

## 📄 Script 1 : `load_json.py`

### 🎯 Rôle du script

Ce script est responsable de :
- créer une **SparkSession configurée pour Delta Lake**,
- définir le **schéma des données JSON**,
- lire les fichiers JSON **en mode streaming**.

Il correspond à la **phase d’ingestion brute** du pipeline.

---

### 🔍 Fonctionnement

#### 1. Création de la SparkSession
Spark est configuré pour :
- utiliser **Delta Lake**,
- permettre la lecture et l’écriture de tables Delta.

#### 2. Définition du schéma
Un schéma explicite est fourni afin de :
- éviter l’inférence automatique,
- garantir la cohérence des types,
- améliorer les performances.

#### 3. Lecture en streaming
Les fichiers JSON sont lus avec :
- `readStream`
- une option `maxFilesPerTrigger` pour simuler un flux continu.

👉 Même si la source est un dossier de fichiers, Spark les traite comme **un flux**.

---

### 📌 Résultat

Le script expose un DataFrame `df` :
- de type **streaming**,
- contenant les données brutes des capteurs,
- prêt à être transformé dans la suite du pipeline.

---

## 📄 Script 2 : `stream_spark_only.py`

### 🎯 Rôle du script

Ce script implémente la **pipeline Bronze** :

- nettoyage des données,
- filtrage des valeurs invalides,
- ajout de métadonnées techniques,
- écriture des données dans une **table Delta Bronze**,
- configuration d’un **checkpoint**.

---

### 🔄 Étapes de transformation

#### 1. Nettoyage et filtrage
- suppression des valeurs nulles,
- exclusion des valeurs négatives ou incohérentes.

Objectif : éliminer les données manifestement invalides.

---

#### 2. Harmonisation des champs
- renommage de `timestamp` en `event_time` pour distinguer :
  - le **temps de l’événement**,
  - du temps d’ingestion.

---

#### 3. Ajout de métadonnées d’ingestion
- ajout d’un champ `ingestion_ts`.

👉 Cela permet :
- de tracer quand la donnée est entrée dans le système,
- de faciliter le debug et l’audit.

---

#### 4. Déduplication avec watermark
Une stratégie de déduplication est mise en place :
- basée sur `(event_time, device_id)`,
- avec un **watermark** de 2 minutes.

👉 Le watermark permet d’éviter que Spark garde en mémoire
tous les événements vus depuis le début du stream.

---

#### 5. Projection finale
Seules les colonnes utiles sont conservées pour la table Bronze.

---

### 💾 Écriture dans Delta Lake (Bronze)

Les données sont écrites :
- au format **Delta**,
- en mode `append`,
- avec un **checkpoint dédié**.

Le checkpoint permet :
- de reprendre le traitement après un crash,
- d’éviter le retraitement des mêmes fichiers,
- d’assurer la **tolérance aux pannes**.

---

## 🟫 Pourquoi parler de “Bronze” ?

La couche Bronze :
- contient des données **encore proches du brut**,
- mais déjà **exploitables techniquement**,
- sert de base aux transformations ultérieures (Silver, Gold).

Dans un contexte réel, le Bronze peut être :
- totalement brut,
- ou légèrement nettoyé (comme ici).

👉 Pour un exercice pédagogique, ce niveau de nettoyage est acceptable
et facilite la compréhension.

---

## ✅ Conclusion

Ce projet permet aux étudiants de :
- comprendre le **streaming Spark**,
- manipuler des **DataFrames streaming**,
- découvrir **Delta Lake**,
- appréhender la notion de **pipeline robuste et tolérante aux pannes**.

Il constitue une **première brique essentielle** avant d’aborder :
- les couches Silver (données normalisées),
- et Gold (données agrégées pour l’analytique).

---
## 🔑 À retenir 

- **Streaming ≠ batch** : les données arrivent progressivement
- **Bronze = première couche** du data lake
- Le **checkpoint est obligatoire** en streaming
- Delta Lake permet des pipelines **robustes et fiables**

---
## résumé du pipeline

┌──────────────────────────┐
│ Fichiers JSON (IoT) │
│ capteurs, mesures │
│ données brutes │
└─────────────┬────────────┘
│
│ readStream (JSON)
▼
┌──────────────────────────┐
│ Spark Structured │
│ Streaming │
│ │
│ - lecture continue │
│ - schéma explicite │
└─────────────┬────────────┘
│
│ Transformations basiques
▼
┌──────────────────────────┐
│ Nettoyage & Filtrage │
│ │
│ - suppression des NULL │
│ - filtrage valeurs < 0 │
│ - renommage timestamp │
│ - ajout ingestion_ts │
│ - déduplication │
└─────────────┬────────────┘
│
│ writeStream (Delta)
▼
┌──────────────────────────┐
│ Delta Lake - Bronze │
│ │
│ - données encore proches │
│ du brut │
│ - format transactionnel │
│ - base pour Silver │
└─────────────┬────────────┘
│
│ checkpoint
▼
┌──────────────────────────┐
│ Checkpoint │
│ │
│ - reprise après crash │
│ - pas de relecture │
│ - tolérance aux pannes │
└──────────────────────────┘

## Utilisation de docker
Le Dockerfile prépare un environnement Spark reproductible, copie le code et les données dans le conteneur, et lance automatiquement la pipeline Bronze.

### NB: a propos du watermark

  Temps 1 : Comment le Watermark est mis à jour

  À la fin de chaque micro-batch, Spark effectue ce calcul :


   1. Il regarde le timestamp le plus élevé parmi les données qu'il vient de traiter (le max(event_time) du batch).
   2. Il soustrait le délai que vous avez défini. C'est votre "seuil de retard".
       * Valeur potentielle du watermark = max(event_time) - "2 minutes"
   3. Règle cruciale : Le watermark ne peut jamais reculer. Spark met donc à jour sa valeur interne avec le maximum entre sa valeur actuelle et la nouvelle
      valeur potentielle.
       * Nouveau Watermark = MAX(Watermark actuel, Valeur potentielle du watermark)


  Exemple :
   * Le watermark actuel est à 10:30.
   * Un nouveau batch arrive avec un max(event_time) de 10:35.
   * Spark calcule : 10:35 - 2 minutes = 10:33.
   * Il met à jour : MAX(10:30, 10:33) = 10:33. Le watermark a avancé à 10:33.

  Temps 2 : Comment le Watermark est utilisé pour filtrer


  Maintenant que le watermark est à jour, quand un nouveau batch arrive pour être traité, Spark applique cette règle à chaque ligne :

  > Est-ce que l'`event_time` de cette ligne est plus ancien que le watermark actuel ?
  > (if row.event_time < watermark_actuel)


   * Si OUI : La ligne est considérée comme trop en retard et est ignorée (dropped).
   * Si NON : La ligne est acceptée et peut être traitée (par exemple, pour la déduplication).



# ERREURS ET APPRENTISSAGES
🧩 Partie 2 – Mise en pratique
2.1 Pipeline de streaming simple (JSON → Delta Lake – Bronze)

🎯 Objectif pédagogique

A/ On explore les fichiers sources pour identifier le schéma: 

timestamp → timestamp
device_id → string
building → string
floor → integer
type → string
value → double
unit → string

B/ Lancer le stream (docker ou sur la machine)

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
        --> installer le package python ne suffit pas, il faut le jar coté JVM (java virtual machine) --> quand on lance spark, c'est la JVM qui fait tout le travail lourd (PySpark parle à la JVM et fait ainsi le lien entre le script Python et la JVM)
        --> pour executer le main.py, on déclare le package utilisé dans le terminal: spark-submit --packages io.delta:delta-core_2.12:2.2.0

* erreurs de permissions docker 