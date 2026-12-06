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
Voici le README régénéré avec la section **« Positionnement du projet » complétée**. J’ai conservé le reste du contenu et ajouté une présentation claire de la portée du projet, des compétences démontrées et de ses limites.

````markdown
# Projet principal — Synthea + Airflow + Dataproc + dbt Fusion

> **À faire sur GitHub :** remplacer Kestra par Airflow partout dans le projet.

## Informations générales

| Élément | Détail |
|---|---|
| **Nom du dépôt** | `DEHUB/01-synthea-airflow-dataproc-dbt/` |
| **Période** | Octobre–novembre 2026 |
| **Technologies** | Airflow, Dataproc Serverless, PySpark, Google Cloud Storage (GCS), BigQuery et dbt Fusion |

**Objectif :** construire un pipeline de données de santé de bout en bout à partir des données synthétiques Synthea.

- **Airflow** orchestre les étapes.
- **Dataproc** exécute les traitements PySpark.
- **GCS** stocke les fichiers bruts et préparés.
- **BigQuery** héberge les tables de staging et les modèles analytiques.
- **dbt Fusion** s’exécute localement et transforme les données dans BigQuery.

## Architecture du pipeline

```text
Données synthétiques Synthea
        ↓
Google Cloud Storage — fichiers CSV bruts
        ↓
Airflow — orchestration
        ↓
Dataproc Serverless — traitements PySpark
        ↓
Google Cloud Storage — données nettoyées en Parquet
        ↓
BigQuery — tables de staging
        ↓
dbt Fusion exécuté en local — modèles SQL et tests
        ↓
BigQuery — tables analytiques finales
```

## Récupérer les données Synthea

Synthea est un générateur de dossiers médicaux synthétiques. Pour commencer, télécharge un jeu d’exemple au format CSV, puis dépose les fichiers dans ton bucket GCS.

### Liens officiels

- [Page des téléchargements Synthea](https://synthetichealth.github.io/downloads.html)
- [Page officielle de Synthea et jeux d’exemple](https://synthetichealth.github.io/synthea/)
- [Dépôt GitHub et instructions pour générer tes propres données](https://github.com/synthetichealth/synthea)

### Recommandation pour démarrer

Télécharge un jeu d’exemple CSV de petite taille. Il sera plus simple et plus rapide à utiliser pendant le développement qu’une grosse archive.

Tu peux aussi générer toi-même les données avec Synthea. Cela permet de contrôler la taille de la population et de régénérer les données. Vérifie la configuration pour activer l’export CSV si nécessaire.

### Fichiers à utiliser

Pour la première version du projet, commence avec ces trois fichiers :

- **`patients.csv`** — informations synthétiques sur les patients : naissance, sexe, adresse, données démographiques et décès éventuel.  
  **Utilisation :** dimension patients, calcul de tranches d’âge et analyses par région.
- **`encounters.csv`** — rencontres médicales : dates, type de rencontre, patient, établissement et autres champs disponibles.  
  **Utilisation :** analyses du nombre de rencontres par période.
- **`conditions.csv`** — conditions ou problèmes de santé associés aux patients et aux rencontres.  
  **Utilisation :** analyse des principales conditions par groupe démographique.

### Fichiers à ajouter ensuite

- `observations.csv` — mesures et résultats observés, par exemple certaines valeurs cliniques.
- `medications.csv` — médicaments associés aux patients ou aux rencontres.
- `procedures.csv` — procédures réalisées.
- `organizations.csv` — organisations ou établissements.
- `providers.csv` — professionnels de santé.

Les fichiers et les colonnes disponibles peuvent varier selon le jeu téléchargé ou la configuration utilisée pour générer les données. Avant de créer les tables BigQuery, inspecte les en-têtes des CSV et vérifie leurs colonnes.

### Organisation locale suggérée

```text
data/
└── synthea/
    ├── patients.csv
    ├── encounters.csv
    ├── conditions.csv
    ├── observations.csv
    └── medications.csv
```

### Organisation suggérée dans GCS

```text
gs://<bucket>/raw/patients/patients.csv
gs://<bucket>/raw/encounters/encounters.csv
gs://<bucket>/raw/conditions/conditions.csv
```

Pour les premières analyses, le trio `patients.csv`, `encounters.csv` et `conditions.csv` suffit.

> **Attention :** les données Synthea sont synthétiques et ne correspondent pas à de vrais patients. Le projet est destiné à une démonstration technique et ne doit pas servir à tirer des conclusions médicales sur une population réelle.

## Rôle des composants

### Airflow

- Orchestre les différentes tâches et leurs dépendances.
- Gère les reprises et le suivi des exécutions.
- Vérifie les fichiers d’entrée.
- Lance les jobs Dataproc.
- Peut orchestrer les chargements dans BigQuery.
- Peut lancer dbt si dbt est installé dans un environnement accessible à Airflow.

Les jobs PySpark sont exécutés sur Dataproc, dans Google Cloud.

### Dataproc Serverless + PySpark

- Exécute les traitements distribués PySpark à la demande.
- Nettoie et prépare les données Synthea.
- Écrit les résultats préparés, idéalement en Parquet, dans GCS.
- Évite de gérer un cluster Spark permanent pour ce projet de démonstration.

### Google Cloud Storage (GCS)

- Stocke les fichiers CSV bruts.
- Stocke les fichiers préparés en Parquet.
- Sépare les données par étape, par exemple `raw/` et `curated/`.

### BigQuery

- Héberge les tables de staging chargées à partir des fichiers préparés.
- Exécute les modèles analytiques construits par dbt.
- Permet d’interroger les données et de connecter un tableau de bord.

### dbt Fusion

- Est installé et exécuté localement.
- Se connecte à BigQuery.
- Construit les modèles SQL dans BigQuery.
- Exécute les tests de qualité et génère la documentation du projet.

> **Important :** dbt Fusion exécuté sur ton ordinateur ne se lance pas automatiquement lorsque Airflow termine un job Dataproc.

Pour la première version :

1. Lance le pipeline Airflow.
2. Vérifie que les tables de staging sont chargées dans BigQuery.
3. Exécute dbt Fusion localement pour créer les modèles analytiques.

Une automatisation complète pourra être ajoutée plus tard, en faisant exécuter dbt par Airflow dans un environnement où dbt Fusion est installé et configuré.

## Organisation du dépôt

```text
01-synthea-airflow-dataproc-dbt/
├── docker-compose.yml
├── airflow/
│   └── dags/
│       └── synthea_pipeline.py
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
├── README.md
└── .env.example
```

### Gestion des secrets

Ne versionne pas les clés JSON, mots de passe ou autres secrets.

- Ajoute au `.gitignore` les fichiers locaux contenant des secrets.
- Fournis un fichier d’exemple sans identifiants sensibles.
- Configure les permissions nécessaires pour accéder à GCS, Dataproc et BigQuery.

## Étapes du pipeline

1. Télécharge le jeu Synthea au format CSV depuis la page officielle, ou génère tes propres données.
2. Pour la première version, sélectionne :
   - `patients.csv`
   - `encounters.csv`
   - `conditions.csv`
3. Vérifie les fichiers :
   - présence des fichiers attendus ;
   - format CSV lisible ;
   - en-têtes présents ;
   - colonnes attendues disponibles.
4. Dépose les fichiers dans le dossier `raw/` du bucket GCS.
5. Lance depuis Airflow les jobs PySpark sur Dataproc Serverless.
6. Nettoie et prépare les données :
   - vérifie et convertis les types ;
   - traite les valeurs manquantes ;
   - supprime ou contrôle les doublons ;
   - applique des règles simples de qualité ;
   - vérifie les volumes traités.
7. Écris les résultats préparés au format Parquet dans un dossier `curated/` de GCS.
8. Charge les fichiers préparés dans des tables de staging BigQuery.
9. Exécute dbt Fusion localement pour créer les modèles analytiques dans BigQuery.
10. Lance les tests dbt et vérifie les résultats.
11. Consulte les logs et les états des exécutions Airflow.
12. Interroge les tables finales dans BigQuery ou connecte-les à un tableau de bord.

## Analyses à présenter

- Nombre de patients par tranche d’âge.
- Nombre de patients par région.
- Nombre de rencontres médicales par période.
- Principales conditions médicales par groupe démographique.
- Contrôles de qualité :
  - nombre de doublons ;
  - nombre de champs manquants ;
  - nombre de lignes traitées ;
  - volumes avant et après nettoyage.
- Tests dbt :
  - clés uniques ;
  - valeurs obligatoires non nulles ;
  - relations entre modèles ;
  - valeurs acceptées, si pertinent.

## Livrables portfolio

- Un dépôt Git contenant :
  - les DAGs Airflow ;
  - les scripts PySpark ;
  - le projet dbt ;
  - les tests.
- Un `docker-compose.yml` permettant de lancer Airflow localement.
- Un README expliquant :
  - l’architecture ;
  - les liens pour récupérer les données Synthea ;
  - les fichiers sélectionnés ;
  - les étapes de traitement ;
  - la configuration de l’environnement ;
  - les commandes pour exécuter dbt localement ;
  - les choix techniques.
- Un schéma du pipeline.
- Des captures des exécutions Airflow.
- Les résultats des tests dbt.
- Des exemples de requêtes BigQuery ou un petit tableau de bord.
- Une présentation du fonctionnement général :
  - Airflow orchestre le pipeline ;
  - PySpark s’exécute sur Dataproc ;
  - GCS stocke les fichiers ;
  - BigQuery héberge les tables ;
  - dbt Fusion tourne localement et transforme les données dans BigQuery.

## Positionnement du projet

Ce projet est un **projet de portfolio orienté ingénierie des données**. Il montre comment concevoir et réaliser un pipeline de données de santé, depuis des fichiers CSV bruts jusqu’à des tables analytiques prêtes à être interrogées.

### Ce que le projet démontre

- La conception d’une architecture de données sur Google Cloud.
- L’orchestration de tâches et de dépendances avec Airflow.
- Le traitement de données distribuées avec PySpark sur Dataproc Serverless.
- L’organisation des données dans GCS selon leurs étapes de traitement, notamment `raw/` et `curated/`.
- Le chargement et l’exploitation de données dans BigQuery.
- La transformation de données avec dbt Fusion.
- La mise en place de contrôles de qualité et de tests dbt.
- La documentation d’un projet, la gestion des configurations et la protection des secrets.
- La création d’analyses à partir de tables préparées et de modèles analytiques.

### Périmètre de la première version

La première version privilégie un pipeline compréhensible et démontrable :

- trois fichiers d’entrée : `patients.csv`, `encounters.csv` et `conditions.csv` ;
- des traitements PySpark exécutés sur Dataproc Serverless ;
- des données préparées stockées au format Parquet dans GCS ;
- des tables de staging dans BigQuery ;
- des modèles analytiques et des tests exécutés avec dbt Fusion en local.

Dans cette version, dbt Fusion n’est pas automatiquement déclenché par Airflow. L’exécution locale permet de développer et de valider les modèles analytiques avant d’envisager une automatisation complète.

### Limites et précautions

- Les données sont synthétiques et ne représentent pas des patients réels.
- Les analyses servent à démontrer des compétences techniques ; elles ne constituent pas des résultats médicaux ou épidémiologiques.
- Les fichiers et leurs colonnes peuvent varier selon le jeu Synthea utilisé. Il faut inspecter les CSV avant de définir les schémas et les transformations.
- La configuration et les coûts des services Google Cloud doivent être maîtrisés pendant les essais.
- Les clés, mots de passe et autres identifiants sensibles ne doivent jamais être ajoutés au dépôt Git.

### Évolutions possibles

- Ajouter les fichiers `observations.csv`, `medications.csv`, `procedures.csv`, `organizations.csv` et `providers.csv`.
- Ajouter des contrôles de qualité et des métriques détaillés à chaque étape du pipeline.
- Automatiser l’exécution de dbt depuis Airflow, dans un environnement où dbt Fusion est installé et configuré.
- Mettre en place des alertes en cas d’échec ou de données invalides.
- Ajouter un tableau de bord connecté aux tables analytiques BigQuery.
- Documenter les coûts, les choix d’architecture et les pistes d’optimisation.
````
Query. Pour démarrer simplement, télécharge les CSV Synthea et utilise `patients.csv`, `encounters.csv` et `conditions.csv`.
