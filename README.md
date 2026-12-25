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
# 📋 Open Damir Pipeline — Kestra + Dataproc + BigQuery + dbt Fusion + Terraform + GitHub Actions (GCP)

![Kestra](https://img.shields.io/badge/Kestra-7137ff?style=for-the-badge)
![Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Dataproc](https://img.shields.io/badge/Dataproc-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-4285F4?style=for-the-badge&logo=googlebigquery&logoColor=white)
![dbt Fusion](https://img.shields.io/badge/dbt_Fusion-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-844FBA?style=for-the-badge&logo=terraform&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)

> Projet portfolio en cours de conception : les étapes ci-dessous constituent des objectifs, pas des fonctionnalités déjà implémentées.

## 🎯 Objectif

Construire un pipeline sur Google Cloud pour ingérer, contrôler et analyser les dépenses d'assurance maladie françaises à partir de la base ouverte **Open Damir**, un jeu de données volumineux qui justifie l'usage de Spark sur Dataproc.

## 📌 Informations générales

| Élément | Valeur |
| --- | --- |
| Dépôt | `DEHUB/01-opendamir-kestra-dataproc-bigquery-dbt/` |
| Environnement | Google Cloud |
| Projet GCP | `note` (remplacer par l'identifiant réel du projet) |
| Jeu de données | Open Damir : base complète sur les dépenses d'assurance maladie interrégimes |
| Technologies | Kestra, Dataproc (PySpark), BigQuery, dbt Fusion, Terraform, GitHub Actions, Python, pytest |
| Périmètre cible | Janvier 2018 – décembre 2025 (8 années, 96 mois attendus) |
| Mode de chargement | Historique, incrémental mensuel, backfill, idempotent |
| Stockage | Bucket Cloud Storage pour les fichiers bruts ; datasets BigQuery `damir_raw` (brut) et `damir_mart` (analytique) |

## 💬 Pitch recruteur (à utiliser une fois le projet réalisé)

> « J'ai construit un pipeline cloud sur Google Cloud à partir d'Open Damir, la base ouverte interrégimes des dépenses d'assurance maladie de l'Assurance Maladie française. L'infrastructure GCP — bucket Cloud Storage, datasets BigQuery, comptes de service et Dataproc — est provisionnée avec Terraform. Kestra orchestre les étapes, Dataproc ingère et prépare les fichiers mensuels volumineux avec Spark, BigQuery stocke les données brutes et analytiques, et dbt Fusion crée les modèles analytiques et exécute les tests de qualité. GitHub Actions automatise la validation du code, les tests et le déploiement contrôlé de l’infrastructure et des flows Kestra. »

## 📥 Données à récupérer

- [ ] Télécharger les fichiers mensuels Open Damir depuis data.gouv.fr : <https://www.data.gouv.fr/datasets/open-damir-base-complete-sur-les-depenses-dassurance-maladie-interregimes>
- [ ] Consulter la présentation officielle sur le site de l'Assurance Maladie : <https://www.assurance-maladie.ameli.fr/etudes-et-donnees/open-damir-depenses-sante-interregimes>
- [ ] Télécharger la documentation des variables (environ 55 variables, 6 axes d'analyse : période, prestation, organisme de prise en charge, bénéficiaire, professionnel exécutant et professionnel prescripteur).
- [ ] Retenir le périmètre 2018–2025 ; commencer par janvier 2024, puis intégrer le reste selon les phases décrites ci-dessous. Mesurer les volumes compressés et décompressés, le nombre de lignes et les temps de traitement avant de dimensionner Spark.
- [ ] Examiner les fichiers, les colonnes, les formats et les clés avant de concevoir les modèles.
- [ ] Téléverser les fichiers sources dans le bucket Cloud Storage (`data/raw`).
- [ ] Noter la date de téléchargement, le millésime et le nom exact des fichiers retenus.

> ⚠️ Open Damir contient des données **agrégées** de remboursements : aucun patient n'est identifiable et les montants sont soumis aux règles de diffusion. Le périmètre déclaré inclut les soins de ville, les établissements médico-sociaux, les établissements de soins privés et les prestations en espèces. Ne pas l'assimiler à l'ensemble des dépenses nationales de santé.

## 📅 Périmètre historique recommandé — 2018 à 2025

La [page officielle Open Damir de l’Assurance Maladie](https://www.assurance-maladie.ameli.fr/etudes-et-donnees/open-damir-depenses-sante-interregimes) couvre janvier 2009 à décembre 2025. Les fichiers CSV mensuels sont proposés dans des archives ZIP annuelles. Le périmètre retenu comprend **8 années, soit 96 fichiers mensuels attendus** si chaque mois est présent.

| Période | Mois attendus | Intérêt analytique |
|---|---:|---|
| 2018–2019 | 24 | Construire un point de référence avant la crise sanitaire |
| 2020–2021 | 24 | Étudier les ruptures et variations associées à la période de crise sanitaire |
| 2022–2024 | 36 | Examiner les évolutions après la crise, notamment par prestation et zone |
| 2025 | 12 | Actualiser les indicateurs et simuler l'arrivée de nouvelles partitions |
| **Total** | **96** | **Historique complet du projet** |

Le découpage géographique est passé de neuf à treize zones en 2015. Le choix de 2018 évite cette rupture structurelle, sans garantir la stabilité de toutes les autres variables ni de toutes les modalités. Harmoniser les nomenclatures et vérifier les changements de champ pour chaque millésime.

### Stratégie progressive de chargement

- [ ] **Développement : janvier 2024** — tester sur un échantillon puis sur le mois complet.
- [ ] **Intégration : janvier–mars 2024** — tester les dépendances, les contrôles qualité, les partitions et les réexécutions.
- [ ] **Historique : janvier 2018–décembre 2024** — charger les 84 partitions mensuelles, sans dupliquer les mois déjà traités.
- [ ] **Incrémental : janvier–décembre 2025** — ajouter les 12 mois un par un ou par lots contrôlés ; ne pas relancer l'historique.
- [ ] **Backfill : septembre–décembre 2023** — simuler la republication de ces mois à partir des fichiers corrigés. L'Assurance Maladie indique que deux variables (PSPE_PSP_STJ et TOP_PRS_FJ5) ont été réintégrées dans ces fichiers. Ne pas prétendre posséder les versions anciennes si elles ne sont pas disponibles.
- [ ] **Idempotence** — rejouer un mois identique, vérifier les nombres de lignes et les sommes des mesures.
- [ ] **Extension optionnelle : 2015–2017** — à envisager uniquement après validation du périmètre principal et du budget cloud.

### Organisation technique des partitions

- GCS : `data/raw/year=YYYY/month=MM/` ; conserver le fichier source et son empreinte.
- BigQuery : partition mensuelle sur une colonne DATE correspondant au mois de remboursement ; clustering selon les requêtes réellement utilisées.
- Kestra : paramètres `start_month`, `end_month` pour le backfill et le chargement ciblé.
- Spark : traitement par mois ou lot de mois ; validation des schémas avec gestion des anomalies.
- dbt Fusion : modèles incrémentaux compatibles BigQuery, avec remplacement contrôlé des partitions traitées et tests d'intégrité.
- Manifeste : mois, URL, version/empreinte, statut, volumes, rejets et durée. Un fichier modifié doit déclencher un retraitement contrôlé, pas un simple ajout.

## 🗂️ Données à examiner

Selon les variables réellement présentes dans les fichiers téléchargés :

- [ ] La date de paiement ou de liquidation et le type de flux, qui définissent le grain mensuel des données.
- [ ] Le régime d'assurance (régime, caisse) et le grand argentier, qui permettent les comparaisons interrégimes.
- [ ] La spécialité du prescripteur et la zone de prescription (CZP), à traiter comme des codes textuels.
- [ ] La catégorie et la nature de prestation (consultations, médicaments, LPP, ATIH, etc.).
- [ ] Les montants : base de remboursement, montants remboursés, montants dépensés, honoraires, taux de remboursement.
- [ ] Les dénombrements, quantités et coefficients ; vérifier leur définition et leur caractère additif. Ne pas assimiler un dénombrement à un nombre de bénéficiaires distincts.

> ⚠️ Les variables et leur libellé peuvent évoluer entre millésimes. Vérifier la documentation de l'année utilisée avant de définir les tables, et ne jamais supposer la présence d'une variable sans l'avoir constatée.

## 🧭 Architecture

```mermaid
flowchart TD
    G["GitHub — code versionné"] --> CI["GitHub Actions — CI : tests et validations"]
    CI --> CD["CD — déploiement contrôlé"]
    CD --> TF["Terraform — infrastructure GCP"]
    CD --> KC["Kestra — flows versionnés"]
    CD --> ART["Jobs Spark et projet dbt Fusion — artefacts versionnés"]
    TF -.-> ST["Cloud Storage — fichiers bruts"]
    TF -.-> DP["Dataproc — jobs PySpark"]
    TF -.-> BQ["BigQuery — damir_raw"]
    TF -.-> M["BigQuery — damir_mart"]
    OM["Open Damir — CSV mensuels 2018–2025"] --> ST
    KC -.-> ST
    KC -.-> DP
    KC -.-> DBT["dbt Fusion — transformations et tests"]
    ART -.-> DP
    ART -.-> DBT
    ST --> DP --> BQ --> DBT --> M
    DP --> R["Rejets et audit — GCS"]
    DBT --> Q["Résultats des tests"]
    classDef cloud fill:#4285f4,color:#fff,stroke:#1d4ed8
    classDef ci fill:#2088ff,color:#fff,stroke:#1757a6
    classDef orchestration fill:#7137ff,color:#fff,stroke:#4c1d95
    class ST,DP,BQ,M cloud
    class CI,CD ci
    class KC orchestration
```

GitHub Actions valide et déploie les changements de code et d'infrastructure ; Kestra reste responsable de l'orchestration des traitements de données, des retries et backfills.

## 🛠️ Infrastructure as Code — Terraform

L'infrastructure GCP est décrite en code dans un dossier `terraform/` du dépôt et provisionnée avant toute exécution du pipeline.

Ressources provisionnées :

- Activation des API nécessaires (Cloud Storage, BigQuery, Dataproc, Compute Engine, IAM).
- Bucket Cloud Storage pour les fichiers Open Damir bruts et les fichiers d'audit.
- Datasets BigQuery `damir_raw` et `damir_mart` (localisation et expiration configurées).
- Dataproc : activation du service et, selon l'option retenue, définition d'un cluster éphémère réutilisable ou configuration des jobs Dataproc Serverless.
- Comptes de service dédiés avec privilèges minimaux : jobs Dataproc, exécution dbt, exécution Kestra.
- Attribution des rôles IAM correspondants (`roles/dataproc.worker`, `roles/bigquery.dataEditor`, `roles/bigquery.jobUser`, `roles/storage.objectAdmin`, etc.).

Arborescence :

```text
terraform/
├── versions.tf          # version de Terraform et provider google
├── backend.tf           # état distant dans un bucket GCS
├── main.tf              # bucket, datasets BigQuery, Dataproc, comptes de service, IAM
├── variables.tf
├── outputs.tf           # noms du bucket, des datasets et des comptes de service
└── envs/
    ├── dev.tfvars
    └── prod.tfvars
```

Commandes de référence :

```bash
terraform init
terraform plan  -var-file=envs/dev.tfvars
terraform apply -var-file=envs/dev.tfvars
terraform destroy -var-file=envs/dev.tfvars   # uniquement après vérification et sauvegarde des ressources à conserver
```

Règles : état distant verrouillé dans un bucket GCS dédié ; aucun secret dans les fichiers `.tfvars` (identifiants fournis par variables d'environnement ou Secret Manager) ; aucune clé de compte de service versionnée ; privilèges minimaux pour chaque compte de service ; cluster Dataproc détruit après les jobs, ou jobs Serverless, afin de limiter les coûts. Le bucket de stockage de l’état Terraform doit être créé séparément avant terraform init et préservé lors de la destruction de l’environnement.

## ⚙️ CI/CD — GitHub Actions

### Objectif

Automatiser l'intégration continue (CI) et la livraison/déploiement continu (CD) de l'infrastructure Terraform, des flows Kestra, des jobs PySpark et des modèles dbt Fusion. Déployer en développement d'abord, puis en production après validation. Les données ne sont pas versionnées dans Git.

### CI — Pull Request et push sur main

| Étape | Contrôle |
|---|---|
| GitHub Actions | Checkout, versions d'outils verrouillées, dépendances reproductibles |
| Python / Spark | pytest sur de petits jeux de données : schéma, agrégats, erreurs et idempotence |
| Terraform | `terraform fmt -check -recursive`, `terraform init -backend=false`, `terraform validate` |
| Terraform plan | Plan Dev authentifié sur une PR de confiance ; inspection des modifications et destructions |
| Kestra | Valider les flows YAML avec l'action officielle Kestra ou la CLI contre une instance de test compatible |
| dbt Fusion | `dbt parse` si compatible avec la version installée ; `dbt build` sur un dataset CI isolé pour les tests d'intégration autorisés |
| Résultats | Publier rapports de tests, journaux assainis et statut de la CI ; bloquer la fusion en cas d'échec |

Les PR issues de forks n'obtiennent pas de secrets ni d'accès aux ressources GCP. Les tests autonomes sur petits jeux de données doivent pouvoir fonctionner sans cloud. Les tests cloud sont réservés aux branches ou workflows de confiance et utilisent un dataset temporaire distinct.

### CD — Déploiement après fusion dans main

- [ ] Après une CI réussie, préparer le plan Terraform Dev à partir du commit exact à déployer.
- [ ] Appliquer uniquement le plan validé de l'environnement Dev.
- [ ] Publier les scripts PySpark et le projet dbt versionnés par SHA Git dans un emplacement contrôlé.
- [ ] Déployer les flows Kestra pointant vers ces versions d'artefacts via l'action officielle de déploiement ou la CLI.
- [ ] Exécuter un smoke test sur un échantillon ou un mois défini, puis les tests dbt associés.
- [ ] En cas d'échec : arrêter le déploiement, conserver les journaux et revenir à la dernière version validée du code et des flows. Les modifications d'infrastructure et des données nécessitent une procédure de restauration spécifique ; pas de rollback automatique destructif.
- [ ] Promouvoir la même version vers Prod via `workflow_dispatch` et approbation si disponible pour le dépôt ; utiliser un plan Terraform propre à Prod.
- [ ] Empêcher les exécutions concurrentes sur le même environnement avec `concurrency`.

Ne pas rejouer le chargement des 96 mois à chaque push. Le déploiement est dissocié de l'exécution métier : Kestra programme les traitements, pilote les retries et effectue les backfills à la demande.

### Sécurité et accès GCP

- Workload Identity Federation (OIDC GitHub) avec identifiants de courte durée ; aucune clé JSON de compte de service dans GitHub.
- Autorisations GitHub Actions réduites : `contents: read`, `id-token: write` uniquement pour les jobs qui doivent s'authentifier.
- Comptes de service CI/CD, Kestra et Dataproc distincts, rôles IAM limités à chaque environnement et ressource.
- Contraindre la fédération au dépôt et aux branches/environnements autorisés ; utiliser secrets ou mécanisme d'authentification sécurisé pour l'instance Kestra.
- Utiliser une instance Kestra joignable par le runner (runner auto-hébergé si réseau privé), sans exposer une interface privée sans protection.
- Verrouiller les versions de Terraform, providers, Python, Spark, dbt Fusion et des actions tierces (SHA immuable si possible).
- Stocker l'état Terraform et les plans potentiellement sensibles dans un espace protégé ; ne pas publier de secrets dans les logs.
- Définir les budgets GCP, contrôler les octets analysés BigQuery et limiter les tests Dataproc à de petits volumes.

### Architecture CI/CD

```mermaid
flowchart TD
    A["Pull Request"] --> B["GitHub Actions — CI"]
    B --> C["pytest + validation Terraform + validation Kestra + dbt"]
    C --> D{"CI réussie ?"}
    D -->|Non| E["Corriger le code"]
    E --> A
    D -->|Oui| F["Fusion dans main"]
    F --> G["Terraform plan / apply Dev"]
    G --> H["Déploiement des artefacts et flows Kestra"]
    H --> I["Smoke test + dbt build Dev"]
    I --> J{"Validation réussie ?"}
    J -->|Non| K["Arrêt et retour à une version validée"]
    J -->|Oui| L["Approbation production"]
    L --> M["Déploiement Prod"]
    M --> N["Kestra — exécutions mensuelles et backfills"]
```

### Workflows à créer

| Fichier | Déclencheur | Rôle |
|---|---|---|
| `.github/workflows/ci.yml` | `pull_request`, `push` sur main | Tests et validations statiques |
| `.github/workflows/cd-dev.yml` | Version main validée / exécution contrôlée | Plan et déploiement Dev, smoke test |
| `.github/workflows/cd-prod.yml` | `workflow_dispatch` + approbation | Promotion vers Prod, plan et déploiement contrôlés |

Ressources officielles : [CI/CD Kestra](https://kestra.io/docs/version-control-cicd/cicd), [Workload Identity Federation pour CI/CD GCP](https://docs.cloud.google.com/iam/docs/workload-identity-federation-with-deployment-pipelines), [GitHub Actions](https://docs.github.com/actions), [dbt](https://docs.getdbt.com/), [Terraform](https://developer.hashicorp.com/terraform/docs).

## 🔄 Étapes du pipeline

- [ ] Provisionner l'infrastructure avec Terraform : API, bucket Cloud Storage, datasets BigQuery et comptes de service (`terraform apply`).
- [ ] Télécharger les fichiers mensuels Open Damir et la documentation des variables.
- [ ] Vérifier les fichiers, les en-têtes, les formats, les codes (régime, CZP, prestation) et les unités des montants.
- [ ] Téléverser les données sources dans le bucket Cloud Storage.
- [ ] Vérifier que les datasets BigQuery `damir_raw` et `damir_mart` ont bien été créés par Terraform.
- [ ] Lancer des jobs Dataproc (Spark) pour lire les fichiers depuis le bucket, les préparer et les charger dans BigQuery — via un cluster éphémère ou des jobs Dataproc Serverless.
- [ ] Créer un flow Kestra pour orchestrer les étapes et leurs dépendances.
- [ ] Utiliser dbt Fusion pour construire les modèles analytiques dans BigQuery.
- [ ] Ajouter des tests de qualité et examiner leurs résultats.
- [ ] Comparer les volumes sources et traités, et documenter les lignes rejetées.
- [ ] Tester le chargement incrémental mensuel, le backfill 2023 et l’idempotence.
- [ ] Mettre en place GitHub Actions : CI, déploiement Dev et promotion Prod.

## 📊 Analyses à présenter

À adapter aux variables réellement disponibles dans les fichiers :

- [ ] Évolution mensuelle et annuelle des montants remboursés, toutes prestations confondues puis par catégorie de prestation.
- [ ] Comparaison des dépenses entre régimes d'assurance (régime général, MSA et régimes spéciaux présents dans la base, selon le dictionnaire du millésime).
- [ ] Répartition des dépenses par spécialité prescriptrice ou zone de prescription (CZP), si les variables sont présentes.
- [ ] Montants dépensés, base de remboursement et montants remboursés : cohérence entre ces mesures et calcul des taux effectifs.
- [ ] Volumes avant et après transformation, lignes rejetées et anomalies détectées.
- [ ] Comparer les périodes 2018–2019, 2020–2021 et 2022–2025, en tenant compte des évolutions de périmètre et des nomenclatures.
- [ ] Calculer la variation mensuelle et annuelle (en euros courants) et comparer les mêmes mois d’une année à l’autre pour tenir compte de la saisonnalité.
- [ ] Présenter les variations par prestation et zone ; distinguer mesures de volume et de montant. Les comparaisons restent descriptives et ne démontrent pas un effet causal de la crise.

> ⚠️ Présenter les résultats comme des analyses de la base ouverte utilisée, avec son millésime et son périmètre : elles décrivent des dépenses agrégées de remboursements, pas des parcours individuels de patients.

## 🧪 Contrôles qualité

- [ ] Vérifier les types et les champs obligatoires à partir de la documentation du millésime utilisé.
- [ ] Définir le grain de chaque table (par exemple : mois, régime, prestation, spécialité) avant de tester l'unicité des clés.
- [ ] Traiter les codes de régime, de spécialité et de CZP comme du texte afin de préserver les codes alphanumériques.
- [ ] Ne jamais remplacer une valeur masquée ou non significative par zéro, et conserver les indicateurs de diffusion de la source.
- [ ] Vérifier les ruptures de série et les changements de périmètre entre millésimes avant de comparer les années.
- [ ] Comparer les volumes à chaque étape et distinguer les valeurs manquantes des valeurs égales à zéro.
- [ ] Ajouter des tests dbt : unicité, non-nullité, relations et valeurs acceptées.
- [ ] Contrôler la présence des mois attendus et les ruptures de schéma, comparer les agrégats sources/cibles au grain approprié et vérifier les résultats après backfill.
- [ ] Mesurer les temps de traitement, la quantité de données lues et les coûts par lot ; documenter les résultats réellement observés.

## 📁 Organisation du dépôt

```text
01-opendamir-kestra-dataproc-bigquery-dbt/
├── README.md
├── docker-compose.yml             # Kestra local, si utilisé
├── .gitignore
├── .env.example                   # variables GCP, sans secret
├── data/
│   └── raw/                       # fichiers téléchargés, non versionnés
├── kestra/
│   └── flows/
│       └── damir_pipeline.yml
├── dataproc/
│   └── jobs/                      # jobs Spark d'ingestion et de préparation
├── terraform/
│   ├── versions.tf
│   ├── backend.tf                 # état distant GCS
│   ├── main.tf                    # bucket, datasets, Dataproc, IAM
│   ├── variables.tf
│   ├── outputs.tf
│   └── envs/
│       ├── dev.tfvars
│       └── prod.tfvars
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.example.yml       # exemple de profil BigQuery, sans secret
│   └── models/
│       ├── staging/
│       └── marts/
├── tests/
│   ├── test_spark_transformations.py
│   └── test_idempotence.py
├── .github/
│   └── workflows/
│       ├── ci.yml
│       ├── cd-dev.yml
│       └── cd-prod.yml
└── docs/
    ├── architecture.md
    ├── data_dictionary.md
    ├── dataset_limitations.md
    ├── historical_scope.md
    ├── ci_cd.md
    └── runbook.md
```

## ✅ Livrables portfolio

- [ ] Dépôt Git avec le flow Kestra, les jobs Dataproc, le projet dbt et la configuration Terraform.
- [ ] README avec les étapes de configuration GCP (projet, bucket, datasets, authentification) et d'exécution.
- [ ] Infrastructure reproductible : `terraform apply` provisionne les ressources décrites après initialisation du projet GCP, de l’authentification et du backend.
- [ ] Schéma de l'architecture du pipeline.
- [ ] Dictionnaire des variables Open Damir utilisées et de leurs définitions par millésime.
- [ ] Résultats des tests et contrôles qualité.
- [ ] Exemples de requêtes BigQuery et résultats analytiques.
- [ ] Documentation des limites d'Open Damir (données agrégées, périmètre des prestations couvertes, secret statistique, évolutions de variables).
- [ ] Aucun fichier de données volumineux, mot de passe ni clé de compte de service dans Git.
- [ ] Historique 2018–2025 et manifeste des 96 partitions attendues, bilan des mois réellement chargés.
- [ ] Preuves de chargement incrémental, de backfill et d’idempotence.
- [ ] Workflows GitHub Actions, rapports CI, traces de déploiement Dev/Prod et procédure de reprise.
- [ ] Benchmark Spark et suivi des coûts mesurés.

## 📌 Positionnement

Projet analytique **cloud sur Google Cloud** utilisant Kestra, Dataproc, BigQuery, dbt Fusion, Terraform et GitHub Actions, appliqué à des données de santé françaises volumineuses. Il met en pratique l'infrastructure as code avec Terraform, l'ingestion et la préparation distribuées avec Spark sur Dataproc — à dimensionner selon la volumétrie mesurée des fichiers mensuels Open Damir — puis la transformation dans BigQuery. Il complète le projet OpenMedic × FINESS (Bruin + Polars + GCS + BigQuery) en couvrant le provisionnement, l’orchestration et le traitement distribué, ainsi que l’industrialisation CI/CD sur un thème de santé cohérent.

**Données :** Open Damir — base complète sur les dépenses d'assurance maladie interrégimes (Assurance Maladie / SNDS, via data.gouv.fr).

> ⚠️ Rappel : Open Damir est une base **agrégée** de remboursements extraite du SNDS. Elle permet de travailler sur des volumes réels et volumineux, mais ne décrit pas de patients individuels et ne doit pas être interprétée comme des statistiques au niveau des personnes.
