Voici le projet mis à jour avec dbt initialisé dans un dossier et connecté directement à BigQuery, sans asset Python d'orchestration.

---

# 📋 PROJET PRIORITAIRE POST-ZOOMCAMP

## 🏥 Cnam Open Data Pipeline — ELT avec Bruin, dbt et BigQuery

| | |
|:---|:---|
| **📂 Repo** | `DEHUB/01-cnam-health-pipeline/` |
| **☁️ Projet GCP** | `note` (ton Google Cloud Project principal) |
| **🎯 Objectif** | Pipeline ELT reproductible sur données publiques CNAM, avec documentation des particularités et limites de chaque source |

---

## 💡 Pitch recruteur

> « J'ai construit un pipeline ELT reproductible sur des jeux de données publics de l'Assurance Maladie. Bruin gère l'ingestion et l'orchestration ; dbt transforme les données dans BigQuery, construit les modèles analytiques et exécute les tests. J'ai documenté les millésimes, les codes géographiques et les règles de confidentialité propres aux sources — la comorbidité, les professionnels de santé et les dépenses de soins via API — puis exposé les indicateurs dans un dashboard Looker Studio. »

---

## 🧭 Architecture déployée sur GCP (`note`)

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        BRUIN (orchestration)                             │
│                    ┌─────────────────┐                                    │
│                    │   .bruin.yml    │  ← hors dépôt (secrets GCP)       │
│                    └─────────────────┘                                    │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
    ┌───────────────────────────────┼───────────────────────────────┐
    ▼                               ▼                               ▼
┌─────────────┐              ┌─────────────┐              ┌─────────────────┐
│  Source 1   │              │  Source 2   │              │   Source 3      │
│ API JSON    │              │   CSV       │              │    CSV          │
│ data.ameli  │              │ data.gouv   │              │  data.gouv      │
│ comorbidité │              │ professionnels│            │  dépenses       │
└──────┬──────┘              └──────┬──────┘              └───────┬─────────┘
       │                            │                             │
       └────────────────────────────┼─────────────────────────────┘
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    BIGQUERY — dataset `cnam_raw`                         │
│  cnam_raw.comorbidites  │  cnam_raw.professionnels  │  cnam_raw.depenses │
│  (chargé via API)       │  (chargé via CSV)        │  (chargé via CSV)  │
└─────────────────────────────────────────────────────────────────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                         dbt (transformation)                             │
│                    dbt init dans dossier cnam_dbt/                       │
│                    profiles.yml → connexion BigQuery `note`              │
│                                                                          │
│   staging/           intermediate/            marts/                    │
│   ├── stg_comorbidites.sql    ├── int_territoires_normalises.sql   ├── dim_*        │
│   ├── stg_professionnels.sql  ├── int_mesures_qualifiees.sql       └── fact_*       │
│   └── stg_depenses.sql                                                               │
│                                                                          │
│   + tests : nullités, unicité, intégrité référentielle, seuils           │
│   + docs auto-générées via dbt docs                                      │
└─────────────────────────────────────────────────────────────────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    BIGQUERY — dataset `cnam_mart`                        │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                      LOOKER STUDIO (dashboard)                           │
│   Page 1 : Comorbidité    │  Page 2 : Professionnels  │  Page 3 : Dépenses │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 🔗 Sources de données confirmées

| # | Famille | Source | URL | Type | Accès |
|---|---------|--------|-----|------|-------|
| 1 | **Comorbidité** | API data.ameli.fr | `https://data.ameli.fr/explore/assets/comorbidites/api/` | JSON | API avec pagination |
| 2 | **Professionnels de santé** | CSV data.gouv.fr | `https://www.data.gouv.fr/datasets/acces-aux-soins-patientele-medecin-traitant-moyenne-des-medecins-generalistes-par-territoire-departement-region-par-annee/` | CSV | Téléchargement direct |
| 3 | **Dépenses de soins** | CSV data.gouv.fr | `https://www.data.gouv.fr/datasets/donnees-nationales-sur-les-depenses-dassurance-maladie-relatives-aux-soins-de-ville` | CSV | Téléchargement direct |

---

## 📊 Périmètre des données actualisé

| Famille | Indicateurs envisagés | Grain | Source | Particularités |
|---------|----------------------|-------|--------|--------------|
| **Comorbidité** | Bénéficiaires, prévalence par pathologie, taux de comorbidité | pathologie × année (agrégat national) | API data.ameli | Pagination obligatoire, champs JSON imbriqués possibles |
| **Professionnels de santé** | Effectifs médecins traitants, patientèle moyenne, densité | territoire (département/région) × année | CSV data.gouv | Corse 2A/2B, DOM, métropole vs hors métropole |
| **Dépenses de soins** | Montants remboursés, nombre de remboursements, bénéficiaires | type de prestation × mode de remboursement × année | CSV data.gouv | Régime général uniquement, hors hospitalisation et ALD , agrégat national |

> **⚠️ Impossibilité de croisement** : Les 3 sources n'ont **pas le même niveau géographique** — seuls les professionnels ont un découpage département/région. La comorbidité et les dépenses sont agrégées nationalement ou sur des zonages différents. Documenter cette limitation.

---

## 🔄 Étapes du pipeline

### 1. Ingestion — Bruin

| Asset | Source | Type Bruin | Détail technique |
|-------|--------|-----------|----------------|
| `comorbidites.asset.yml` | API data.ameli | **Asset Python** | requêtes paginées, gestion du rate limiting, flattening JSON |
| `professionnels.asset.yml` | CSV data.gouv | ingestr ou Python | téléchargement + chargement direct |
| `depenses.asset.yml` | CSV data.gouv | ingestr ou Python | téléchargement + chargement direct |

---

### 2. dbt initialisé dans le repo

**Initialisation** (à faire une fois) :

```
cd 01-cnam-health-pipeline/
dbt init cnam_dbt
# Choix : BigQuery, oauth ou service account, projet note
```

**Configuration connexion** dans `cnam_dbt/profiles.yml` :

```
cnam_dbt:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: service-account
      project: note
      dataset: cnam_raw
      keyfile: /chemin/vers/cle-service-account.json  # dev local
      threads: 4
      timeout_seconds: 300
    
    prod:
      type: bigquery
      method: service-account-json
      project: note
      dataset: cnam_mart
      # keyfile_json via variable d'environnement DBT_ENV_SECRET_BIGQUERY_KEY
      threads: 4
      timeout_seconds: 300
```

**Fichier example versionné** : `cnam_dbt/profiles.yml.example` (sans secrets)

---

### 3. Modélisation dbt — ajustée aux sources

```
cnam_dbt/
├── models/
│   ├── staging/
│   │   ├── stg_comorbidites.sql
│   │   ├── stg_professionnels.sql
│   │   └── stg_depenses.sql
│   ├── intermediate/
│   │   ├── int_territoires_normalises.sql
│   │   └── int_mesures_qualifiees.sql
│   └── marts/
│       ├── dim_annee.sql
│       ├── dim_pathologie.sql
│       ├── dim_territoire.sql
│       ├── dim_prestation.sql
│       ├── fact_comorbidite.sql
│       ├── fact_densite_professionnels.sql
│       └── fact_depenses_soins.sql
│
├── tests/
│   ├── assert_json_parsing.sql
│   ├── assert_geo_consistency.sql
│   └── assert_suppression_flags.sql
│
├── macros/
│   └── utils/
│       └── flatten_json.sql
│
└── dbt_project.yml
    # name: 'cnam_dbt'
    # models: +materialized: table
    # surcharget dataset par environnement
```

> **Suppression de `dim_specialite.sql`** : La source professionnels ne contient pas de spécialité détaillée, uniquement médecins généralistes traitants.

---

### 4. Règles de données — spécifiques aux sources retenues

| Règle | Application |
|-------|-------------|
| **Confidentialité API** | La comorbidité via API data.ameli a des seuils de non-diffusion. Conserver les valeurs brutes, créer `is_suppressed` si documenté. |
| **Géographie désynchronisée** | `code_geo_source` conservé ; `code_geo_normalise` NULL pour comorbidité/dépenses si non disponible. Documenter. |
| **Champs JSON API** | La comorbidité peut retourner des objets imbriqués. Stocker sous forme de string JSON dans `cnam_raw`, parser en staging. |
| **Rupture série professionnels** | Vérifier si la définition "médecin traitant" change (2016 : instauration du parcours de santé). |

---

### 5. Tests dbt — spécifiques ajoutés

- cohérence géographique : fact_comorbidite sans code_geo_normalisé (source agrégée)
- parsing JSON réussi : champs extraits non NULL quand raw JSON l'est
- pagination complète : comparer lignes ingérées avec total annoncé API
- seuils confidentialité : valeur masquée flaguée, jamais remplacée par zéro

---

### 6. Orchestration — commandes séparées documentées

Pas de script Python run_dbt.py. Séquence manuelle puis CI :

```
# 1. Bruin ingestion
bruin run --environment prod assets/ingestion/

# 2. Vérification données chargées
bq query --project_id note "SELECT COUNT(*) FROM cnam_raw.comorbidites"

# 3. dbt build
cd cnam_dbt/
dbt build --target prod

# 4. Vérification tests
# Résultats dans stdout + BigQuery audit logs
```

Version CI (script shell coordonné) :

```
#!/bin/bash
# run_pipeline.sh — documenté comme orchestrateur manuel/CI, pas Bruin natif
set -e
bruin run --environment prod ../assets/ingestion/
cd ../cnam_dbt && dbt build --target prod
```

---

## ☁️ Configuration GCP (`note`)

### Structure BigQuery

| Dataset | Tables | Purpose |
|---------|--------|---------|
| `note.cnam_raw` | `comorbidites`, `professionnels`, `depenses` | Données brutes post-ingestion |
| `note.cnam_mart` | `dim_*`, `fact_*` | Modèles analytiques |

### Service Account IAM

| Rôle | Utilisation |
|------|-------------|
| `roles/bigquery.dataEditor` | Charger données Bruin |
| `roles/bigquery.jobUser` | Exécuter jobs dbt |
| `roles/bigquery.dataViewer` | Lecture Looker Studio |

### Fichiers secrets (hors dépôt)

| Fichier | Stockage |
|---------|----------|
| `.bruin.yml` | CI/CD secrets ou Secret Manager |
| `cnam_dbt/profiles.yml` | Généré CI via variables d'environnement |
| clé service account JSON | Secret Manager GCP |

### Fichiers example versionnés

| Fichier | Contenu |
|---------|---------|
| `cnam_dbt/profiles.yml.example` | Structure sans keyfile ni clés |
| `.bruin.yml.example` | Structure sans credentials |

---

## 📈 Dashboard Looker Studio

| Page | Titre | Source | Limites affichées |
|------|-------|--------|-------------------|
| 1 | Comorbidité — prévalence et taux | data.ameli API | Échelle nationale, seuils non-diffusi |
| 2 | Professionnels de santé — densité | data.gouv CSV | Département/région, définition médecin traitant post-2016 |
| 3 | Dépenses de soins — évolution | data.gouv CSV | Régime général, hors ALD-hospitalisation, pas de répartition géo |

> **Avertissement obligatoire** : « Les données présentées ne couvrent pas le même périmètre géographique selon les indicateurs. Aucun croisement géographique n'est possible entre les sources. »

---

## 🧪 Mesures à produire

| Mesure | Méthode | Outil GCP |
|--------|---------|-----------|
| Jeux et millésimes intégrés | Inventaire assets exécutés | Bruin logs → Cloud Logging |
| Lignes chargées et rejetées | Logs ingestion + requêtes SQL | BigQuery audit |
| Territoires reconnus | Comptage post-normalisation | BigQuery |
| Valeurs absentes ou masquées | Comptage par source et millésime | BigQuery + documentation |
| Durée Bruin | Timestamps pipeline start/end | Cloud Logging |
| Durée dbt | `dbt build` logs | Cloud Logging |
| Coût BigQuery | Bytes billed par requête | Cloud Billing export → BigQuery |

---

## 📁 Structure repo mise à jour

```
01-cnam-health-pipeline/
├── README.md
├── .gitignore
│
├── .bruin.yml                          ← HORS DÉPÔT
├── .bruin.yml.example
├── pipeline.yml
│
├── assets/
│   ├── ingestion/
│   │   ├── comorbidites.asset.yml
│   │   ├── comorbidites_ingest.py
│   │   ├── professionnels.asset.yml
│   │   └── depenses.asset.yml
│   └── quality/                        ← contrôles post-ingestion optionnels
│       └── check_row_counts.sql
│
├── cnam_dbt/                           ← dbt init ici
│   ├── dbt_project.yml
│   ├── profiles.yml                    ← HORS DÉPÔT (généré CI)
│   ├── profiles.yml.example
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_comorbidites.sql
│   │   │   ├── stg_professionnels.sql
│   │   │   └── stg_depenses.sql
│   │   ├── intermediate/
│   │   │   ├── int_territoires_normalises.sql
│   │   │   └── int_mesures_qualifiees.sql
│   │   └── marts/
│   │       ├── dim_annee.sql
│   │       ├── dim_pathologie.sql
│   │       ├── dim_territoire.sql
│   │       ├── dim_prestation.sql
│   │       ├── fact_comorbidite.sql
│   │       ├── fact_densite_professionnels.sql
│   │       └── fact_depenses_soins.sql
│   ├── tests/
│   │   ├── assert_json_parsing.sql
│   │   ├── assert_geo_consistency.sql
│   │   └── assert_suppression_flags.sql
│   └── macros/
│       └── utils/
│           └── flatten_json.sql
│
├── scripts/
│   └── run_pipeline.sh                 ← coordonne Bruin + dbt
│
├── terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── tfvars/
│   │   └── note.tfvars
│   └── outputs.tf
│
├── docs/
│   ├── architecture.png
│   ├── data_dictionary.md
│   ├── sources_limitations.md
│   └── LEARNINGS.md
│
├── data/
│   └── sample/
│
└── .github/
    └── workflows/
        └── ci.yml                      ← auth GCP, génère profiles.yml, run_pipeline.sh
```

---

## ✅ Checklist de livraison

- [ ] Sources vérifiées : 3 URLs accessibles, formats confirmés API/CSV/CSV
- [ ] Asset API testé : pagination complète, pas de perte de données
- [ ] Bruin ingère vers `note.cnam_raw`
- [ ] dbt init puis dbt build réussi sur `note`, tests passent
- [ ] Orchestration documentée : commandes séparées ou script shell coordonné
- [ ] Géographie : incohérences documentées, pas de croisement possible
- [ ] JSON API : parsing flattening testé et documenté
- [ ] Dashboard 3 pages avec avertissements périmètre visibles
- [ ] Coûts mesurés via Cloud Billing export
- [ ] Terraform plan/apply/destroy testé sur projet `note`
- [ ] dbt docs générée et accessible ou versionnée

---

# Projet Synthea + Kestra + Dataproc + dbt Fusion ( faire d'abord sans automatisation de dbt avec kestra puis teser avec )

> Pipeline de données de santé synthétiques de bout en bout : **Kestra** orchestre les traitements, **Dataproc Serverless** exécute PySpark, **GCS** stocke les fichiers, **BigQuery** héberge les tables et **dbt Fusion** construit les modèles analytiques.

---

## Présentation

Ce dépôt présente la construction d’un pipeline de données à partir de fichiers CSV produits par [Synthea](https://synthetichealth.github.io/synthea/), un générateur de dossiers médicaux synthétiques.

Le pipeline prépare les données avec PySpark sur Dataproc Serverless, stocke les résultats en Parquet dans Google Cloud Storage, puis les charge dans BigQuery. Les transformations analytiques et les tests sont exécutés avec dbt Fusion depuis un environnement local.

### Objectifs

- Mettre en œuvre une architecture de données cloud de bout en bout.
- Orchestrer les étapes avec Kestra.
- Traiter des données distribuées avec PySpark et Dataproc Serverless.
- Séparer les zones brutes et préparées dans GCS.
- Charger les données préparées dans BigQuery.
- Construire des modèles analytiques et des tests avec dbt Fusion.
- Documenter les contrôles de qualité et le fonctionnement du pipeline.

### Période du projet

Octobre–novembre 2026.

---

## Architecture

```text
Données synthétiques Synthea
        │
        ▼
Google Cloud Storage — fichiers CSV bruts
        │
        ▼
Kestra — orchestration des tâches
        │
        ▼
Dataproc Serverless — traitements PySpark
        │
        ▼
Google Cloud Storage — données préparées en Parquet
        │
        ▼
BigQuery — tables de staging
        │
        ▼
dbt Fusion — transformations et tests
        │
        ▼
BigQuery — modèles analytiques
```

### Responsabilités des composants

| Composant | Rôle |
|---|---|
| **Kestra** | Orchestre les tâches, vérifie les prérequis, lance les traitements et suit les exécutions. |
| **Dataproc Serverless** | Exécute les jobs PySpark sans nécessiter de cluster Spark permanent. |
| **PySpark** | Nettoie, vérifie et prépare les fichiers Synthea. |
| **GCS** | Stocke les données brutes et les fichiers préparés en Parquet. |
| **BigQuery** | Héberge les tables de staging et les modèles analytiques. |
| **dbt Fusion** | Exécute localement les transformations SQL, les tests et la génération de documentation. |

---

## Données Synthea

Synthea génère des dossiers médicaux synthétiques. Les données utilisées dans ce projet ne représentent pas de vrais patients.

### Sources officielles

- [Téléchargements Synthea](https://synthetichealth.github.io/downloads.html)
- [Site officiel et jeux d’exemple](https://synthetichealth.github.io/synthea/)
- [Dépôt GitHub et instructions de génération](https://github.com/synthetichealth/synthea)

Pour commencer, utilise un jeu d’exemple CSV de petite taille ou génère tes propres données. Si tu génères les fichiers, vérifie que l’export CSV est activé dans la configuration Synthea.

### Fichiers de la première version

| Fichier | Description | Utilisation prévue |
|---|---|---|
| `patients.csv` | Données démographiques et informations sur les patients. | Dimension patients, tranches d’âge et analyses géographiques. |
| `encounters.csv` | Rencontres médicales, dates, types et références aux patients. | Analyses du nombre de rencontres par période. |
| `conditions.csv` | Conditions ou problèmes de santé associés aux patients et aux rencontres. | Analyse des principales conditions par groupe démographique. |

Les colonnes peuvent varier selon la version ou la configuration de Synthea. Inspecte les en-têtes des fichiers avant de définir les schémas et les tables BigQuery.

### Fichiers envisageables pour une extension

- `observations.csv` — mesures ou résultats observés.
- `medications.csv` — médicaments associés aux patients ou aux rencontres.
- `procedures.csv` — procédures réalisées.
- `organizations.csv` — organisations ou établissements.
- `providers.csv` — professionnels de santé.

### Exemple d’organisation des données

```text
data/
└── synthea/
    ├── patients.csv
    ├── encounters.csv
    ├── conditions.csv
    ├── observations.csv
    └── medications.csv
```

Dans GCS :

```text
gs://<bucket>/raw/patients/patients.csv
gs://<bucket>/raw/encounters/encounters.csv
gs://<bucket>/raw/conditions/conditions.csv
```

---

## Fonctionnement du pipeline

### 1. Préparer les données d’entrée

Télécharge ou génère les fichiers Synthea, puis vérifie :

- que les fichiers attendus sont présents ;
- que les CSV sont lisibles et possèdent des en-têtes ;
- que les colonnes nécessaires sont disponibles ;
- que les fichiers sont placés dans les chemins `raw/` prévus dans GCS.

### 2. Déclencher l’orchestration Kestra

Le flow Kestra décrit les tâches et leur ordre d’exécution. Il peut notamment :

- vérifier les fichiers d’entrée ;
- fournir les paramètres nécessaires aux traitements ;
- lancer les jobs sur Dataproc Serverless ;
- suivre leur état et conserver les logs ;
- orchestrer les chargements vers BigQuery, si cette étape est incluse dans la configuration.

### 3. Traiter les données avec PySpark

Les jobs PySpark lisent les CSV depuis GCS, appliquent les préparations prévues et écrivent les résultats en Parquet dans la zone `curated/`.

Les transformations doivent inclure, selon les colonnes disponibles :

- vérification et conversion des types ;
- traitement ou signalement des valeurs manquantes ;
- détection et traitement des doublons ;
- contrôles simples de cohérence ;
- suivi des volumes avant et après traitement.

### 4. Charger les tables de staging BigQuery

Les fichiers Parquet préparés sont chargés dans BigQuery. Les tables de staging servent de source aux modèles dbt.

### 5. Construire les modèles avec dbt Fusion

dbt Fusion est exécuté localement dans cette première version. Il transforme les tables de staging en modèles analytiques dans BigQuery et exécute les tests de qualité.

> **Important :** dbt Fusion lancé sur un ordinateur local ne démarre pas automatiquement à la fin du flow Kestra. Le déroulement initial est donc : lancer le pipeline Kestra, vérifier les tables de staging dans BigQuery, puis lancer dbt localement. L’automatisation de dbt pourra être ajoutée ultérieurement dans un environnement où dbt Fusion est installé et configuré.

---

## Structure du dépôt

```text
01-synthea-kestra-dataproc-dbt/
├── docker-compose.yml
├── kestra/
│   └── flows/
│       └── synthea_pipeline.yml
├── spark/
│   └── jobs/
│       ├── clean_patients.py
│       ├── prepare_encounters.py
│       └── prepare_conditions.py
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_patients.sql
│   │   │   ├── stg_encounters.sql
│   │   │   └── stg_conditions.sql
│   │   └── marts/
│   │       ├── dim_patients.sql
│   │       ├── fact_encounters.sql
│   │       └── condition_indicators.sql
│   ├── tests/
│   └── README.md
├── tests/
├── data/
│   └── synthea/
│       └── .gitkeep
├── .env.example
├── .gitignore
└── README.md
```

Les fichiers de données locaux ne sont pas nécessairement versionnés. Le dossier `data/synthea/` est un emplacement de travail suggéré.

---

## Modèles analytiques prévus

Les modèles peuvent être adaptés aux colonnes réellement présentes dans les CSV.

### Staging

- `stg_patients` — données patients préparées pour l’analyse.
- `stg_encounters` — données des rencontres médicales.
- `stg_conditions` — conditions associées aux patients ou aux rencontres.

### Modèles analytiques

- `dim_patients` — dimension patient et attributs démographiques.
- `fact_encounters` — faits de rencontres médicales, analysables par période.
- `condition_indicators` — indicateurs de conditions par groupe démographique.

### Analyses à présenter

- Nombre de patients par tranche d’âge.
- Nombre de patients par région, si les champs nécessaires sont présents.
- Nombre de rencontres médicales par période.
- Principales conditions par groupe démographique.

Les règles de calcul des tranches d’âge et les regroupements géographiques doivent être documentés dans les modèles ou dans la documentation du projet.

---

## Contrôles de qualité

Les traitements et les modèles doivent permettre de suivre, lorsque cela est pertinent :

- le nombre de lignes en entrée et en sortie ;
- le nombre de doublons détectés ;
- le nombre de valeurs manquantes dans les champs importants ;
- les conversions de types effectuées ;
- les lignes rejetées ou mises à l’écart ;
- les résultats des tests dbt.

Tests dbt envisagés :

- unicité des clés ;
- non-nullité des champs obligatoires ;
- validité des relations entre modèles ;
- valeurs acceptées, lorsque des domaines de valeurs sont définis.

---

## Prérequis et configuration

Ce projet nécessite des outils et des ressources configurés pour l’environnement utilisé, notamment :

- Docker et Docker Compose pour exécuter Kestra localement ;
- un projet Google Cloud configuré ;
- un bucket GCS ;
- l’accès à Dataproc Serverless ;
- un dataset BigQuery ;
- les permissions nécessaires pour lire et écrire dans GCS, lancer des jobs Dataproc et accéder à BigQuery ;
- dbt Fusion installé et configuré localement pour se connecter à BigQuery.

Les paramètres précis dépendent de ton projet Google Cloud et de la configuration du flow. Documente-les dans `.env.example` sous forme de noms de variables et de valeurs fictives, sans identifiants réels.

### Gestion des secrets

Ne versionne jamais :

- les clés de comptes de service JSON ;
- les mots de passe ;
- les tokens ;
- les fichiers `.env` contenant des valeurs réelles ;
- toute autre information d’authentification sensible.

Ajoute les fichiers sensibles au `.gitignore`. Le fichier `.env.example` doit uniquement présenter les variables attendues avec des valeurs d’exemple non sensibles.

---

## Exécution

Les commandes exactes dépendent du `docker-compose.yml`, des flows Kestra et de la configuration dbt du dépôt.

### Démarrer Kestra localement

```bash
docker compose up -d
```

Après le démarrage, ouvre l’interface locale de Kestra, charge ou synchronise le flow `synthea_pipeline.yml`, puis exécute-le avec les paramètres requis.

### Contrôler dbt Fusion

Depuis le répertoire `dbt/`, configure la connexion BigQuery pour ton environnement, puis utilise les commandes dbt Fusion prévues par la version installée pour :

1. vérifier la configuration du projet ;
2. construire les modèles ;
3. exécuter les tests ;
4. générer la documentation, si souhaité.

Ajoute dans `dbt/README.md` les commandes réellement validées pour l’environnement choisi. Ne place pas de secret dans les commandes ou les fichiers suivis par Git.

---

## Résultats et livrables portfolio

Le dépôt doit fournir :

- les flows Kestra ;
- les scripts PySpark ;
- le projet dbt et ses tests ;
- le fichier `docker-compose.yml` ;
- un README décrivant l’architecture, les données, la configuration et les étapes d’exécution ;
- un schéma du pipeline ;
- des exemples de requêtes BigQuery ou un petit tableau de bord ;
- des captures des exécutions Kestra ;
- les résultats des tests dbt ;
- des exemples de contrôles de qualité et de volumes traités.

### Points à présenter

- Kestra orchestre les tâches du pipeline.
- PySpark traite les données sur Dataproc Serverless.
- GCS stocke les fichiers bruts et préparés.
- BigQuery héberge les tables de staging et les modèles analytiques.
- dbt Fusion s’exécute localement dans cette première version et transforme les données dans BigQuery.

---

## Limites et usage des données

Les données Synthea sont synthétiques et ne correspondent pas à de vrais patients. Ce projet est destiné à une démonstration technique. Il ne doit pas être utilisé pour tirer des conclusions médicales sur une population réelle. Les champs disponibles et les résultats dépendent du jeu de données choisi et de sa configuration.
