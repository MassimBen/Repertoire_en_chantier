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
# 📋 Open Damir Pipeline — Kestra + Dataproc + BigQuery + dbt Fusion + Terraform (GCP)

## 🎯 Objectif

Construire un pipeline sur Google Cloud pour ingérer, contrôler et analyser les dépenses d'assurance maladie françaises à partir de la base ouverte **Open Damir**, un jeu de données volumineux qui justifie l'usage de Spark sur Dataproc.

## 📌 Informations générales

| Élément | Valeur |
| --- | --- |
| Dépôt | `DEHUB/01-opendamir-kestra-dataproc-bigquery-dbt/` |
| Environnement | Google Cloud |
| Projet GCP | `note` (remplacer par l'identifiant réel du projet) |
| Jeu de données | Open Damir : base complète sur les dépenses d'assurance maladie interrégimes |
| Technologies | Kestra, Dataproc (Spark), BigQuery, dbt Fusion, Terraform |
| Stockage | Bucket Cloud Storage pour les fichiers bruts ; datasets BigQuery `damir_raw` (brut) et `damir_mart` (analytique) |

## 💬 Pitch recruteur

> « J'ai construit un pipeline cloud sur Google Cloud à partir d'Open Damir, la base ouverte interrégimes des dépenses d'assurance maladie de l'Assurance Maladie française. L'infrastructure GCP — bucket Cloud Storage, datasets BigQuery, comptes de service et Dataproc — est provisionnée avec Terraform. Kestra orchestre les étapes, Dataproc ingère et prépare les fichiers mensuels volumineux avec Spark, BigQuery stocke les données brutes et analytiques, et dbt Fusion crée les modèles analytiques et exécute les tests de qualité. »

## 📥 Données à récupérer

- [ ] Télécharger les fichiers mensuels Open Damir depuis data.gouv.fr : <https://www.data.gouv.fr/datasets/open-damir-base-complete-sur-les-depenses-dassurance-maladie-interregimes>
- [ ] Consulter la présentation officielle sur le site de l'Assurance Maladie : <https://www.assurance-maladie.ameli.fr/etudes-et-donnees/open-damir-depenses-sante-interregimes>
- [ ] Télécharger la documentation des variables (environ 55 variables, 6 axes d'analyse : régime, spécialité/CZP, catégorie de prestation, date, grand argentier, zone de prescription).
- [ ] Choisir un périmètre d'années adapté au développement, puis l'élargir : les fichiers annuels sont volumineux (plusieurs centaines de Mo à plusieurs Go en CSV), ce qui justifie Spark sur Dataproc.
- [ ] Examiner les fichiers, les colonnes, les formats et les clés avant de concevoir les modèles.
- [ ] Téléverser les fichiers sources dans le bucket Cloud Storage (`data/raw`).
- [ ] Noter la date de téléchargement, le millésime et le nom exact des fichiers retenus.

> ⚠️ Open Damir contient des données **agrégées** de remboursements : aucun patient n'est identifiable et les montants sont soumis aux règles de diffusion. La base couvre les soins de ville des professions libérales et ne décrit pas l'hospitalisation publique.

## 🗂️ Données à examiner

Selon les variables réellement présentes dans les fichiers téléchargés :

- [ ] La date de paiement ou de liquidation et le type de flux, qui définissent le grain mensuel des données.
- [ ] Le régime d'assurance (régime, caisse) et le grand argentier, qui permettent les comparaisons interrégimes.
- [ ] La spécialité du prescripteur et la zone de prescription (CZP), à traiter comme des codes textuels.
- [ ] La catégorie et la nature de prestation (consultations, médicaments, LPP, ATIH, etc.).
- [ ] Les montants : base de remboursement, montants remboursés, montants dépensés, honoraires, taux de remboursement.
- [ ] Les quantités et le nombre de bénéficiaires, en vérifiant leur définition exacte dans la documentation.

> ⚠️ Les variables et leur libellé peuvent évoluer entre millésimes. Vérifier la documentation de l'année utilisée avant de définir les tables, et ne jamais supposer la présence d'une variable sans l'avoir constatée.

## 🧭 Architecture

```text
Terraform — provisionnement GCP : bucket, datasets, Dataproc, comptes de service et IAM
        ↓
Fichiers mensuels Open Damir (CSV)
        ↓
Cloud Storage — bucket des données brutes
        ↓
Kestra — orchestration
        ↓
Dataproc — jobs Spark : ingestion et préparation
        ↓
BigQuery — dataset brut, damir_raw
        ↓
dbt Fusion — modèles SQL et tests
        ↓
BigQuery — dataset analytique, damir_mart
```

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
terraform destroy -var-file=envs/dev.tfvars   # en fin de projet, pour maîtriser les coûts
```

Règles : état distant verrouillé dans un bucket GCS dédié ; aucun secret dans les fichiers `.tfvars` (identifiants fournis par variables d'environnement ou Secret Manager) ; aucune clé de compte de service versionnée ; privilèges minimaux pour chaque compte de service ; cluster Dataproc détruit après les jobs afin de limiter les coûts.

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

## 📊 Analyses à présenter

À adapter aux variables réellement disponibles dans les fichiers :

- [ ] Évolution mensuelle et annuelle des montants remboursés, toutes prestations confondues puis par catégorie de prestation.
- [ ] Comparaison des dépenses entre régimes d'assurance (régime général et régimes complémentaires présents dans la base).
- [ ] Répartition des dépenses par spécialité prescriptrice ou zone de prescription (CZP), si les variables sont présentes.
- [ ] Montants dépensés, base de remboursement et montants remboursés : cohérence entre ces mesures et calcul des taux effectifs.
- [ ] Volumes avant et après transformation, lignes rejetées et anomalies détectées.

> ⚠️ Présenter les résultats comme des analyses de la base ouverte utilisée, avec son millésime et son périmètre : elles décrivent des dépenses agrégées de remboursements, pas des parcours individuels de patients.

## 🧪 Contrôles qualité

- [ ] Vérifier les types et les champs obligatoires à partir de la documentation du millésime utilisé.
- [ ] Définir le grain de chaque table (par exemple : mois, régime, prestation, spécialité) avant de tester l'unicité des clés.
- [ ] Traiter les codes de régime, de spécialité et de CZP comme du texte afin de préserver les codes alphanumériques.
- [ ] Ne jamais remplacer une valeur masquée ou non significative par zéro, et conserver les indicateurs de diffusion de la source.
- [ ] Vérifier les ruptures de série et les changements de périmètre entre millésimes avant de comparer les années.
- [ ] Comparer les volumes à chaque étape et distinguer les valeurs manquantes des valeurs égales à zéro.
- [ ] Ajouter des tests dbt : unicité, non-nullité, relations et valeurs acceptées.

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
└── docs/
    ├── architecture.md
    ├── data_dictionary.md
    └── dataset_limitations.md
```

## ✅ Livrables portfolio

- [ ] Dépôt Git avec le flow Kestra, les jobs Dataproc, le projet dbt et la configuration Terraform.
- [ ] README avec les étapes de configuration GCP (projet, bucket, datasets, authentification) et d'exécution.
- [ ] Infrastructure reproductible : `terraform apply` recrée l'environnement complet à partir de zéro.
- [ ] Schéma de l'architecture du pipeline.
- [ ] Dictionnaire des variables Open Damir utilisées et de leurs définitions par millésime.
- [ ] Résultats des tests et contrôles qualité.
- [ ] Exemples de requêtes BigQuery et résultats analytiques.
- [ ] Documentation des limites d'Open Damir (données agrégées, périmètre de ville, secret statistique, évolutions de variables).
- [ ] Aucun fichier de données volumineux, mot de passe ni clé de compte de service dans Git.

## 📌 Positionnement

Projet analytique **cloud sur Google Cloud** utilisant Kestra, Dataproc, BigQuery, dbt Fusion et Terraform, appliqué à des données de santé françaises volumineuses. Il met en pratique l'infrastructure as code avec Terraform, l'ingestion et la préparation distribuées avec Spark sur Dataproc — justifiées par la volumétrie des fichiers mensuels Open Damir — puis la transformation dans BigQuery. Il complète le projet CNAM (Bruin + dbt + BigQuery + Terraform) en couvrant le provisionnement, l'orchestration et le traitement à grande échelle sur un thème de santé cohérent.

**Données :** Open Damir — base complète sur les dépenses d'assurance maladie interrégimes (Assurance Maladie / SNDS, via data.gouv.fr).

> ⚠️ Rappel : Open Damir est une base **agrégée** de remboursements extraite du SNDS. Elle permet de travailler sur des volumes réels et volumineux, mais ne décrit pas de patients individuels et ne doit pas être interprétée comme des statistiques au niveau des personnes.


> ⚠️ Rappel : les données sont **synthétiques** — elles permettent de se familiariser avec la structure des données de réclamations Medicare, mais ne permettent pas de tirer des conclusions fiables sur les bénéficiaires Medicare réels.
