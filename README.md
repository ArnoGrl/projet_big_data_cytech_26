# Projet Big Data : Data Engineering pour l'IA (CY Tech, ING3 IA)

Une chaîne de données de bout en bout sur les courses des **taxis jaunes de New York** (fichiers Parquet mensuels
de la [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)) : collecte dans un Data Lake,
nettoyage et ingestion avec Spark, Data Warehouse en flocon, tableau de bord et modèle de prix.

Le rapport est dans [`docs/rapport.pdf`](docs/rapport.pdf), compilé depuis sa source LaTeX,
[`docs/rapport.tex`](docs/rapport.tex). Après une modification, `latexmk -pdf rapport.tex` (TeX Live ou MacTeX)
ou `tectonic rapport.tex`, lancé dans `docs/`, régénère le PDF.

## Architecture

```mermaid
flowchart LR
    TLC["Site de la NYC TLC<br/>Parquet mensuels"] -->|"Ex 1 · Scala"| RAW[("RustFS · Data Lake<br/>nyc-datalake/nyc_raw")]
    RAW -->|"Ex 2 · un job Spark"| VAL{"Validation<br/>16 règles"}
    VAL -->|"branche 1 · valides"| CLEAN[("RustFS<br/>nyc_clean")]
    VAL -->|"branche 1 · rejets"| REJ[("RustFS<br/>nyc_rejected")]
    VAL -->|"branche 2 · transformations"| DW[("PostgreSQL · Data Warehouse<br/>modèle en flocon de l'Ex 3")]
    DW -->|"Ex 4"| DASH["Tableau de bord<br/>Streamlit"]
    CLEAN -->|"Ex 5"| ML["Modèle de prix<br/>scikit-learn"]
    AF(["Airflow · Ex 6 (option)<br/>DAG mensuel"]) -.->|"lance l'Ex 1"| RAW
    AF -.->|"puis l'Ex 2"| VAL
```

| Exercice | Dossier | Technologies | Résultat sur l'année 2025-11 → 2026-10 |
|---|---|---|---|
| 1. Collecte | [`exo1_data_retrieval`](exo1_data_retrieval) | Scala 2.13, Spark 4.2 (S3A) | 12 fichiers dans `nyc_raw/`, envoyés directement dans RustFS |
| 2. Nettoyage et ingestion | [`exo2_data_ingestion`](exo2_data_ingestion) | Scala, Spark, JDBC | 46 431 943 courses lues : 45 176 992 valides, 1 254 951 rejetées |
| 3. Data Warehouse | [`exo3_sql_olap`](exo3_sql_olap) | PostgreSQL 17, SQL | modèle en flocon, faits partitionnés par mois |
| 4. Visualisation | [`exo4_dashboard`](exo4_dashboard) | Python 3.12, uv, Streamlit | tableau de bord connecté à PostgreSQL |
| 5. Machine learning | [`exo5_ml_prediction_service`](exo5_ml_prediction_service) | Python 3.12, uv, scikit-learn | RMSE 6,94 $ sur octobre 2026 (objectif < 10) |
| 6. Orchestration (option) | [`exo6_orchestration`](exo6_orchestration) | Airflow 3.4, Docker | DAG mensuel : Ex 1, Ex 2, puis bilan du chargement |

Chaque dossier a son README : ce qu'il fait, comment le lancer, comment il est testé.

Services de `docker-compose.yml` :

| Service | Rôle | Adresse |
|---|---|---|
| `rustfs` | Data Lake, stockage objet compatible S3 | API `http://localhost:9000`, console `http://localhost:9001/rustfs/console/` (`rustfsadmin` / `rustfsadmin`) |
| `postgres` | Data Warehouse ; les scripts de l'Ex 3 créent les tables au premier démarrage | `localhost:5432`, base `nyc_dw` (`nyc` / `nyc`) |
| `spark-master`, `spark-worker-1`, `spark-worker-2` | cluster Spark du template | interface `http://localhost:8080` |
| `airflow` (profil `airflow`, Ex 6) | orchestration ; ne démarre qu'avec `--profile airflow` | interface `http://localhost:8090` |

Les jobs Spark des Ex 1 et 2 tournent en `local[*]`, dans la JVM lancée par sbt ; l'Ex 2 accepte un autre master
(variable `SPARK_MASTER`). Les identifiants sont des valeurs de développement, identiques à celles du template : les
ports n'écoutent donc que sur cette machine (`127.0.0.1`, variable `BIND_ADDRESS`).

## Installation

Il faut un système Unix (« PC Unix obligatoire », Syllabus p. 2) : macOS, Linux, ou Windows avec **WSL 2**. Sous
Ubuntu et sous WSL, installer d'abord les outils dont SDKMAN a besoin :
`sudo apt update && sudo apt install -y curl zip unzip git`.

1. **Docker** : Docker Desktop sur Mac et sous Windows (intégration WSL 2 activée). Sous Linux, Docker Engine avec le
   plugin `compose` (pour Ubuntu : <https://docs.docker.com/engine/install/ubuntu/>). Ajouter ensuite son utilisateur
   au groupe `docker` (<https://docs.docker.com/engine/install/linux-postinstall/>), puis se déconnecter et se
   reconnecter pour que ce changement soit pris en compte. `docker run --rm hello-world` vérifie l'installation. La
   mémoire à prévoir est donnée plus bas.
2. **SDKMAN**, pour Java et sbt (sur Mac, d'abord `brew install bash`), puis sbt dans la version du projet :
   ```bash
   curl -s "https://get.sdkman.io" | bash      # puis ouvrir un nouveau terminal
   sdk install sbt 1.12.11                     # la version de project/build.properties
   ```
   Sans numéro de version, `sdk install sbt` installe sbt 2.
3. **Java 17 Temurin**. SDKMAN ne propose qu'un Temurin 17 par système, et son identifiant change d'un système à
   l'autre et à chaque mise à jour. Par exemple : `17.0.21.0+9-tem` sur Mac Apple Silicon, `17.0.21.1+2-tem`
   sous Linux x64 et WSL, `17.0.20.1+1-tem` sous Linux ARM et sur Mac Intel. Cette commande installe celui de votre
   système. Si SDKMAN demande d'en faire le Java par défaut, répondre `Y` (ou `n` pour garder votre Java actuel par
   défaut : voir plus bas) :
   ```bash
   sdk install java "$(sdk list java | grep -o '17\.[0-9.+]*-tem' | head -n 1)"
   java -version                               # doit afficher 17
   ```
4. **uv**, pour Python (il installe lui-même Python 3.12) :
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh
   source "$HOME/.local/bin/env"               # ou ouvrir un nouveau terminal
   ```
5. **Le dépôt** :
   ```bash
   git clone https://github.com/ArnoGrl/projet_big_data_cytech_26.git
   cd projet_big_data_cytech_26
   ```
   Sous WSL, cloner dans le système de fichiers Linux (`~/…`), pas dans `/mnt/c`. Sur Mac, éviter un disque exFAT :
   macOS y crée des fichiers `._*` jusque dans `.git/`.

**Mémoire et disque.** Au repos, la stack occupe 2,2 Go, dont 1,1 Go pour PostgreSQL ; Airflow (Ex 6) ajoute environ
1 Go. Au plus fort de l'Ex 2, sbt (1 Go), la JVM du job (4 Go) et la stack demandent environ 9 Go.
- Sur Mac, réserver au moins 6 Go à Docker Desktop (Settings > Resources), 9 Go avec l'Ex 6 : sbt tourne hors de
  Docker.
- Sous Linux, 16 Go de RAM sont conseillés, 12 Go au minimum.
- Sous Windows, WSL 2 ne reçoit par défaut que la moitié de la RAM, et sa machine virtuelle porte à la fois Docker et
  sbt. Créer `%UserProfile%\.wslconfig` avec les deux lignes `[wsl2]` et `memory=10GB`, puis lancer
  `wsl --shutdown` dans PowerShell.
- Le cluster Spark du template ne sert pas aux jobs : `docker compose stop spark-master spark-worker-1
  spark-worker-2` libère 0,8 Go.
- Disque : environ 10 Go pour le parcours de deux mois, 30 Go pour l'année avec l'Ex 6 (sous Linux, surtout dans
  `/var/lib/docker`).

Pourquoi Java 17 : le sujet autorise Java 8, 11 ou 17 (Projet p. 1) et Spark 4.2.0 demande Java 17, 21 ou 25. sbt
s'arrête avec « Java 17 attendu » s'il tourne avec une autre version.

Pour garder un autre Java par défaut (Java 21 pour d'autres projets, par exemple), répondre `n` à l'étape 3, puis
activer Java 17 dans ce dépôt seulement, de l'une de ces deux façons :
- dans chaque terminal, `sdk use java <identifiant>`, avec l'identifiant qu'affiche l'étape 3 ;
- une fois pour toutes : `sdk use java <identifiant>`, puis `sdk env init` à la racine du dépôt, et
  `sdkman_auto_env=true` dans `~/.sdkman/etc/config`.

Le fichier `.sdkmanrc` que crée `sdk env init` reste sur votre machine : git l'ignore, car l'identifiant de Java
dépend du système.

## How to Test

Le parcours complet sur deux mois, depuis la racine du dépôt. Les étapes s'enchaînent sans autre action manuelle.

```bash
# 0. La stack : RustFS, PostgreSQL (tables et données de référence de l'Ex 3), Spark
cp .env.example .env                          # facultatif : sans .env, les mêmes valeurs par défaut s'appliquent
docker compose up -d
java -version                                 # doit afficher 17 (voir Installation, étape 3)

# 1. Collecte : septembre et octobre 2026, envoyés directement dans RustFS
(cd exo1_data_retrieval && sbt test "run 2026-09:2026-10")

# 2. Nettoyage, branche 1 (Parquet propres dans RustFS) et branche 2 (PostgreSQL)
(cd exo2_data_ingestion && sbt test "run --all")

# 3. Le Data Warehouse : comptes par mois (lues = valides + rejetées ; chargées = valides)
docker compose exec postgres psql -U nyc -d nyc_dw -c \
  "SELECT source_month, rows_read, rows_valid, rows_rejected, rows_loaded FROM etl_load_log ORDER BY load_id"

# 4. Le tableau de bord : tests (dont des requêtes sur la base) et PEP 8
(cd exo4_dashboard && uv run pytest && uv run flake8)

# 5. Le modèle : tests, PEP 8, entraînement sur septembre et test sur octobre, puis inférence. Les métriques de
#    l'essai vont dans metrics_essai.json : models/metrics.json garde celles du rapport.
(cd exo5_ml_prediction_service && uv run pytest && uv run flake8 \
  && uv run python train.py --metrics models/metrics_essai.json \
  && uv run python predict.py --month 2026-10 --limit 100000)

# 6. (option) Airflow : construction de l'image, tests du DAG, puis un mois lancé par le scheduler
docker compose --profile airflow up -d --build --wait     # attend qu'Airflow réponde
docker compose exec airflow pytest /opt/airflow/tests
docker compose exec airflow airflow dags trigger nyc_taxi_integration --conf '{"mois": "2026-10"}'
docker compose exec airflow airflow dags unpause nyc_taxi_integration     # lance ce run et la dernière échéance
docker compose exec airflow airflow dags list-runs nyc_taxi_integration   # ou http://localhost:8090
```

Puis, dans un autre terminal, les interfaces : `cd exo4_dashboard && uv run streamlit run app.py` pour le tableau
de bord (http://localhost:8501), et `cd exo5_ml_prediction_service && uv run streamlit run front.py --server.port
8502` pour le formulaire de prédiction (http://localhost:8502).

Avec ces deux mois, l'Ex 5 apprend sur septembre et teste sur octobre : RMSE de 7,17 $, en 30 s environ.

Pour l'année complète, comme dans le rapport : `sbt "run 2025-11:2026-10"` à l'Ex 1. Il faut alors compter environ
10 minutes pour l'Ex 2 (50 s par mois) et 7,2 Go dans PostgreSQL.

Pour repartir de zéro : `docker compose down -v` supprime les conteneurs **et les données** (Data Lake et base).

## Configuration

Toute la configuration passe par des variables d'environnement, listées avec leurs valeurs par défaut dans
[`.env.example`](.env.example) : adresse d'écoute des ports, endpoint et identifiants S3, bucket et préfixes du
Data Lake, connexion PostgreSQL, master Spark de l'Ex 2. Les programmes Scala et Python lisent les mêmes noms.
docker compose lit `.env` tout seul, mais sbt et uv ne voient que les variables du terminal : après avoir modifié
`.env`, les y charger avec `set -a; source .env; set +a`, depuis la racine du dépôt. Le fichier `.env` n'est jamais
versionné.

## Organisation du dépôt

```
.
├── docker-compose.yml          RustFS, PostgreSQL, cluster Spark, Airflow (profil airflow)
├── .env.example                variables d'environnement et valeurs par défaut
├── data/raw/                   téléchargements locaux de l'Ex 1 (mode local ; non versionnés)
├── references/                 taxi_zone_lookup.csv : les 265 zones de la TLC
├── docs/                       rapport (LaTeX et PDF) et captures d'écran
├── exo1_data_retrieval/        Ex 1 : collecte (sbt)
├── exo2_data_ingestion/        Ex 2 : validation et deux branches (sbt)
├── exo3_sql_olap/              Ex 3 : creation.sql, insertion.sql
├── exo4_dashboard/             Ex 4 : tableau de bord (uv)
├── exo5_ml_prediction_service/ Ex 5 : train.py, predict.py, front.py (uv)
└── exo6_orchestration/        Ex 6 (option) : DAG Airflow et image Docker
```

Les noms de dossiers sont ceux du template ; l'annexe du sujet (Projet p. 4) en propose d'autres
(`spark_data_integration/`, `dataviz_exercice4/`…). Le rapport détaille ces écarts.

## Problèmes connus

- **Message SLF4J** au lancement des jobs Spark (`Failed to load class "org.slf4j.impl.StaticLoggerBinder"`) : sans
  gravité. Il vient d'une copie de SLF4J 1.x embarquée dans le SDK AWS ; les logs passent par Log4j 2.
- **Scala 2.13.18 au lieu de 2.13.17** (template) : Spark 4.2.0 est compilé avec 2.13.18, et sbt 1.12 refuse une
  version plus ancienne (« Expected `root / scalaVersion` to be 2.13.18 or later »).
- **`fs.s3a.connection.ssl.enabled`** : le README du template écrit `ssl.enable`, une clé que Hadoop ne lit pas.
- **Port déjà utilisé** (« port is already allocated » ou « address already in use » au `docker compose up`) : un
  autre programme occupe ce port, souvent un PostgreSQL installé sur la machine (5432). Mettre par exemple
  `POSTGRES_PORT=5433` dans `.env`, puis le charger dans le terminal (voir Configuration).
- **Interfaces injoignables depuis Windows** : les ports de Docker n'écoutent que sur `127.0.0.1`. Si le navigateur
  de Windows n'atteint pas la console de RustFS (`http://localhost:9001/rustfs/console/`), mettre
  `BIND_ADDRESS=0.0.0.0` dans `.env`, puis `docker compose up -d` : les ports s'ouvrent alors à tout le réseau.
- **Volume** : un mois occupe de 530 à 690 Mo dans PostgreSQL, index compris ; l'année complète, 7,2 Go.
