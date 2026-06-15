# POC — Pipeline de gestion de tickets clients en temps réel

> Pipeline de données (ETL) temps réel pour l'ingestion, le traitement et l'analyse de tickets clients, construit avec **Redpanda**, **PySpark** et **Docker**.

Ce projet est une **preuve de concept (POC)** réalisée pour InduTech dans le cadre de sa migration vers AWS et Redpanda. Il simule un système de gestion de tickets clients générés en continu : ces tickets sont ingérés en temps réel via Redpanda, traités et agrégés avec PySpark, puis exportés sous forme d'insights exploitables.

L'ensemble de la chaîne est **conteneurisé** et se lance avec une seule commande.

---

## Sommaire

- [Architecture du pipeline](#architecture-du-pipeline)
- [Stack technique](#stack-technique)
- [Structure du projet](#structure-du-projet)
- [Prérequis](#prérequis)
- [Démarrage rapide (Docker)](#démarrage-rapide-docker)
- [Fonctionnement du pipeline](#fonctionnement-du-pipeline)
- [Résultats produits](#résultats-produits)
- [Supervision (monitoring)](#supervision-monitoring)
- [Version locale (développement)](#version-locale-développement)
- [Démonstration vidéo](#démonstration-vidéo)
- [Vers la production](#vers-la-production)

---

## Architecture du pipeline

Le pipeline suit une logique **ETL** (Extract – Transform – Load) :

```mermaid
flowchart LR
    subgraph DOCKER["Environnement Docker — docker-compose"]
        direction LR
        TC["topic-create<br/>Crée le topic<br/>client_tickets"]
        P["producer<br/>Python + kafka-python<br/>Génère les tickets clients"]
        RP[("Redpanda<br/>Broker<br/>topic: client_tickets<br/>Volume persistant")]
        SP["spark-app<br/>PySpark Structured Streaming<br/>Lecture · Transformation · Agrégation"]
        CO["Console Redpanda<br/>Monitoring<br/>localhost:8080"]
    end

    OUT[/"resultats_json/<br/>par_type · par_priorite<br/>par_ville · par_equipe"/]

    TC -->|"1. crée le topic"| RP
    P -->|"2. produit les tickets<br/>redpanda:9092"| RP
    RP -->|"3. consomme le flux<br/>redpanda:9092"| SP
    SP -->|"4. export JSON<br/>foreachBatch"| OUT
    RP -.->|"observe"| CO

    classDef broker fill:#e63946,stroke:#b02a37,color:#fff
    classDef produce fill:#457b9d,stroke:#2c5066,color:#fff
    classDef process fill:#2a9d8f,stroke:#1d6f63,color:#fff
    classDef setup fill:#6c757d,stroke:#495057,color:#fff
    classDef monitor fill:#e9a23b,stroke:#c17d1a,color:#fff
    classDef output fill:#264653,stroke:#1a323b,color:#fff

    class RP broker
    class P produce
    class SP process
    class TC setup
    class CO monitor
    class OUT output
```

| Phase | Composant | Rôle |
|-------|-----------|------|
| **Extract** | `producer` | Génère et envoie les tickets dans Redpanda |
| **Buffer** | `Redpanda` | Stocke le flux dans le topic `client_tickets` |
| **Transform** | `spark-app` | Lit, transforme (assignation d'équipe) et agrège le flux |
| **Load** | `resultats_json/` | Exporte les agrégations en fichiers JSON |

---

## Stack technique

| Outil | Version | Usage |
|-------|---------|-------|
| Redpanda | latest | Broker de streaming (compatible API Kafka) |
| Redpanda Console | latest | Interface web de supervision |
| Python | 3.12 | Langage du producer |
| kafka-python | 3.0.0 | Client de production des messages |
| Apache Spark | 4.1.2 | Moteur de traitement distribué |
| PySpark | 4.1.2 | API Python de Spark (Structured Streaming) |
| spark-sql-kafka | 4.1.2 (Scala 2.13) | Connecteur Spark ↔ Kafka/Redpanda |
| Java | 21 (conteneur) | Runtime de Spark |
| Docker / Docker Compose | — | Conteneurisation et orchestration |

---

## Structure du projet

```
Docker/
├── docker-compose.yml          # Orchestration des 5 services
├── Dockerfile.redpanda         # Image du broker Redpanda
├── Dockerfile.producer         # Image du générateur de tickets
├── Dockerfile.spark            # Image du traitement PySpark
├── requirements-producer.txt   # Dépendances Python du producer
├── producer.py                 # Script générateur de tickets
├── analyse_tickets_pyspark.py  # Script de traitement PySpark
├── resultats_json/             # Sortie : agrégations exportées (généré au lancement)
└── README.md                   # Ce fichier
```

---

## Prérequis

- **Docker** et **Docker Compose** installés et fonctionnels.
- Une connexion internet (au premier lancement, Docker télécharge les images et Spark récupère le connecteur Kafka).
- Être authentifié sur Docker Hub si nécessaire : `docker login`.

> ⚠️ Le premier build de l'image Spark télécharge environ 1 Go (Spark + Java) et prend plusieurs minutes. Les lancements suivants réutilisent le cache et sont quasi instantanés.

---

## Démarrage rapide (Docker)

Depuis le dossier `Docker/`, lancer l'ensemble du pipeline :

```bash
docker compose up -d
```

Cette commande construit les images et démarre les cinq services dans le bon ordre, grâce aux dépendances déclarées (`depends_on`) :

1. **`redpanda`** démarre, puis passe à l'état `healthy` (vérifié par un *healthcheck*).
2. **`topic-create`** crée le topic `client_tickets`, puis s'arrête (`Exited (0)`).
3. **`producer`** et **`spark-app`** démarrent ensemble une fois le topic prêt.
4. **`console`** expose l'interface de supervision sur `localhost:8080`.

**Vérifier l'état des conteneurs :**

```bash
docker compose ps -a
```

**Suivre les logs d'un service** (ex. Spark) :

```bash
docker compose logs -f spark
```

**Arrêter le pipeline :**

```bash
docker compose down
```

> Pour effacer aussi les données persistées de Redpanda :
> `docker compose down -v`

---

## Fonctionnement du pipeline

### 1. Génération des tickets (`producer.py`)

Le producer génère des tickets clients **cohérents** et les envoie dans le topic `client_tickets` toutes les 2 secondes. Chaque ticket contient :

| Champ | Description | Exemple |
|-------|-------------|---------|
| `id_ticket` | Préfixe ville + compteur global (6 chiffres) | `PA000001` |
| `id_client` | Identifiant client aléatoire | `4521` |
| `ville` | Ville d'origine | `Paris` |
| `date_creation` | Horodatage de création | `2026-06-13 14:30:00` |
| `demande` | Intitulé de la demande | `Erreur lors du paiement` |
| `type_demande` | Catégorie de la demande | `Facturation` |
| `priorite` | Priorité (cohérente avec le type) | `Haute` |
| `statut` | Toujours `Ouvert` à la création | `Ouvert` |
| `canal` | Canal de contact | `Chat` |
| `equipe_support` | Équipe assignée (dérivée du type) | `Service Facturation` |

La cohérence est garantie par construction : chaque **demande** est liée à son **type**, chaque **type** détermine la **priorité** possible et l'**équipe** assignée.

### 2. Ingestion et stockage (Redpanda)

Redpanda joue le rôle de **broker** : il reçoit les tickets du producer, les stocke dans le topic `client_tickets` (avec un volume persistant), et les met à disposition des consommateurs. Producer et Spark sont **découplés** — ils ne communiquent jamais directement, ce qui rend le pipeline résilient.

### 3. Traitement et analyse (`analyse_tickets_pyspark.py`)

PySpark, en mode **Structured Streaming**, consomme le flux en continu et réalise :

- **Parsing** : conversion du JSON brut en DataFrame structuré (schéma explicite).
- **Transformation métier** : calcul d'une colonne `equipe_calculee` à partir du `type_demande` (règles `when`/`otherwise`).
- **Agrégations** (insights) :
  - nombre de tickets **par type de demande**
  - nombre de tickets **par priorité**
  - nombre de tickets **par ville**
  - nombre de tickets **par équipe**

La **résilience** est assurée par des *checkpoints* : en cas d'interruption, Spark reprend la lecture là où il s'était arrêté. La **performance** est configurée via le nombre de partitions de shuffle.

### 4. Export des résultats

À chaque micro-batch, les agrégations sont écrites en JSON (via `foreachBatch`) dans le dossier `resultats_json/`, monté sur le disque hôte par un volume Docker.

---

## Résultats produits

Les agrégations sont exportées dans `resultats_json/`, un sous-dossier par analyse :

```
resultats_json/
├── par_type/        # Tickets par type de demande
├── par_priorite/    # Tickets par priorité
├── par_ville/       # Tickets par ville
└── par_equipe/      # Tickets par équipe de support
```

Exemple de contenu (`par_equipe/`) :

```json
{"equipe_calculee":"Support Technique","count":379}
{"equipe_calculee":"Service Facturation","count":264}
{"equipe_calculee":"Service Logistique","count":98}
{"equipe_calculee":"Gestion des Comptes","count":78}
{"equipe_calculee":"Service Client","count":83}
```

Ces fichiers, au format **JSON Lines**, sont directement exploitables par un outil de visualisation ou d'analyse en aval.

---

## Supervision (monitoring)

La **Redpanda Console** est accessible dans un navigateur à l'adresse :

```
http://localhost:8080
```

Elle permet de visualiser le cluster, le topic `client_tickets`, les messages en temps réel, et l'état du broker.

---

## Version locale (développement)

Avant la conteneurisation, le pipeline a été développé et validé **en local** (Windows), avec une approche progressive : compréhension des concepts, puis test de chaque composant séparément, puis assemblage.

Dans cette configuration :

- Redpanda tourne dans Docker, tandis que le producer et PySpark sont exécutés directement avec Python sur la machine hôte.
- Les scripts se connectent au broker via le **listener externe** `localhost:19092` (au lieu de `redpanda:9092` en interne Docker).
- Le connecteur Kafka est chargé via `spark.jars.packages` dans la session Spark.

Le code des scripts gère les deux contextes automatiquement grâce à une **variable d'environnement** :

```python
bootstrap_servers = os.environ.get("BOOTSTRAP_SERVERS", "localhost:19092")
```

- Lancé par Docker → `redpanda:9092` (injecté par le compose).
- Lancé en local → valeur par défaut `localhost:19092`.

Le même code fonctionne ainsi dans les deux environnements sans modification.

---

ur AWS, l'architecture évoluerait :

- **Stockage des résultats** : écriture directe dans un bucket **S3** (`s3a://`) ou dans une base de données (**MySQL**, ou un entrepôt analytique comme Snowflake/Redshift), pour des résultats durables, scalables et exploitables par les outils de visualisation.
- **Cluster Redpanda multi-brokers** : plusieurs brokers pour la tolérance aux pannes.
- **Cluster Spark distribué** : plusieurs nœuds (driver + executors) pour absorber un volume élevé.
- **Lissage de charge** : ajout d'un `maxOffsetsPerTrigger` et d'un `trigger` cadencé pour maîtriser le débit de traitement.

---

_Projet réalisé dans le cadre d'une formation en Data Engineering._
