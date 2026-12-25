# 💊 OpenMedic × FINESS — Pipeline batch de données de santé

**Bruin · Polars · Google Cloud Platform**

![Statut](https://img.shields.io/badge/Statut-En%20conception-orange?style=for-the-badge)

![Bruin](https://img.shields.io/badge/Bruin-6741D9?style=for-the-badge)
![Polars](https://img.shields.io/badge/Polars-0075FF?style=for-the-badge&logo=polars&logoColor=white)
![Google Cloud Storage](https://img.shields.io/badge/Google_Cloud_Storage-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-4285F4?style=for-the-badge&logo=googlebigquery&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?style=for-the-badge)
![Parquet](https://img.shields.io/badge/Apache_Parquet-50ABF1?style=for-the-badge)

> Projet portfolio en cours de conception : les fonctionnalités et résultats ci-dessous constituent des objectifs de réalisation, pas des résultats déjà obtenus.

| Technologie | Rôle |
|---|---|
| Bruin | Orchestration, transformations et qualité |
| Polars | Préparation et traitement |
| Google Cloud Storage | Data Lake |
| BigQuery | Data Warehouse |
| Python | Ingestion |
| GitHub Actions | CI/CD |

## Présentation

Ce projet vise à développer des compétences en **Data Engineering avec Bruin**, en capitalisant sur une expérience professionnelle dans les données de santé.

Dans une perspective Data Engineer GCP, Bruin ne remplace pas directement Snowflake : ces outils ne remplissent pas les mêmes fonctions.

Bruin permet de réunir plusieurs fonctionnalités d'ingestion, de transformation, d'orchestration et de qualité des données au sein d'un même framework.

## Modification de la stack technique

| Technologie initiale | Nouvelle technologie      | Fonction                              |
| -------------------- | ------------------------- | ------------------------------------- |
| Apache Airflow       | Bruin                     | Orchestration des pipelines           |
| Polars               | Polars                    | Préparation et traitement des données |
| Snowflake            | BigQuery                  | Entrepôt de données cloud             |
| Stage Snowflake      | Google Cloud Storage      | Stockage des fichiers                 |
| dbt                  | Bruin SQL                 | Transformations SQL                   |
| Tests dbt            | Bruin Data Quality        | Contrôle qualité                      |
| Documentation dbt    | Bruin + documentation Git | Documentation et dépendances          |

Airflow, Snowflake et dbt sont donc retirés **uniquement pour ce projet**, afin d’approfondir Bruin plutôt que de multiplier les outils ayant des fonctionnalités similaires.

Ce projet consolide également les compétences GCP avant deux projets dédiés au traitement batch et streaming du parcours Professional Data Engineer.

## Compétences Bruin à développer

Le framework prend notamment en charge les DataFrames Polars dans ses assets Python, BigQuery, les transformations SQL, les chargements incrémentaux et les tests de qualité natifs.

| Compétence            | Application dans le projet                |
| --------------------- | ------------------------------------------ |
| Bruin CLI             | Initialisation et exécution du pipeline    |
| Bruin Python Assets   | Téléchargement et traitement avec Polars   |
| Bruin SQL Assets      | Transformations dans BigQuery              |
| Bruin YAML            | Configuration déclarative                  |
| Bruin Connections     | Connexion à GCP                            |
| Bruin Materialization | Tables, vues et chargements incrémentaux   |
| Bruin Data Quality    | Tests natifs et personnalisés              |
| Bruin Lineage         | Visualisation des dépendances              |
| Bruin Jinja           | Paramétrage dynamique des requêtes SQL     |
| Bruin Backfill        | Retraitement des données historiques       |
| Bruin Environments    | Séparation développement et production     |
| Bruin CI/CD           | Validation automatique avec GitHub Actions |

L'objectif est de maîtriser Bruin comme un véritable framework de Data Engineering, et pas seulement de savoir exécuter quelques commandes.

## 📂 DÉPÔT ET ENVIRONNEMENT

**Dépôt Git :** `DEHUB/01-openmedic-finess-pipeline/`

**Technologies principales :** Bruin, Python, Polars, Google Cloud Storage et BigQuery.

**Technologies complémentaires :** Parquet, YAML, SQL, Jinja, Git et GitHub Actions.

**Sources de données :** OpenMedic, FINESS et référentiel géographique INSEE.

**Sujet d'analyse :** consommation de médicaments remboursés en France et répartition territoriale des établissements de santé.

**Type de pipeline :** Batch, multi-sources, incrémental, reproductible et idempotent.

**Niveau cible :** Data Engineer Junior / Junior avancé.

## 🎯 OBJECTIFS

Construire un pipeline batch de bout en bout permettant d'ingérer, de préparer, de contrôler, de stocker et d'analyser des données publiques françaises de santé.

- [ ] Orchestrer l'intégralité du pipeline avec Bruin.
- [ ] Développer des assets Python, SQL et YAML.
- [ ] Ingérer plusieurs années de données OpenMedic.
- [ ] Traiter des fichiers volumineux avec Polars en mode Lazy.
- [ ] Stocker les données brutes et préparées dans Google Cloud Storage.
- [ ] Charger les données dans BigQuery.
- [ ] Construire une architecture Bronze, Silver et Gold.
- [ ] Mettre en place des chargements incrémentaux et des backfills.
- [ ] Développer des contrôles de qualité natifs avec Bruin.
- [ ] Visualiser les dépendances entre les assets.
- [ ] Automatiser la validation du pipeline avec GitHub Actions.
- [ ] Maîtriser les coûts liés aux traitements cloud.

## 📥 DONNÉES

| Source                       | Contenu                                     | Utilisation                       |
| ---------------------------- | ------------------------------------------- | --------------------------------- |
| OpenMedic                    | Remboursements de médicaments               | Table de faits principale         |
| FINESS                       | Établissements sanitaires et médico-sociaux | Enrichissement territorial        |
| COG INSEE                    | Codes géographiques officiels               | Référentiel géographique          |
| Population INSEE (optionnel) | Population par territoire                   | Calcul d'indicateurs par habitant |

**Sources officielles :**

- [Open Medic — data.gouv.fr](https://www.data.gouv.fr/datasets/open-medic-base-complete-sur-les-depenses-de-medicaments-interregimes)
- [Open Medic — Assurance Maladie (2014–2025)](https://www.assurance-maladie.ameli.fr/etudes-et-donnees/open-medic-base-complete-depenses-medicaments)
- [FINESS — Référentiel des établissements](https://www.data.gouv.fr/datasets/finess-extraction-du-fichier-des-etablissements/)
- [INSEE](https://www.insee.fr/)

Commencer par les années 2022, 2023 et 2024, puis intégrer 2025 pour tester le chargement incrémental. Étendre ensuite progressivement le périmètre à cinq ou dix années. Documenter les versions, les licences et l’attribution des sources dans `docs/source_and_license.md`.

**Point de vigilance métier :** Open Medic est disponible au niveau régional (région de résidence du bénéficiaire), et non départemental. Les données FINESS devront être agrégées au niveau régional avant le rapprochement. Vérifier les dictionnaires annuels, la nomenclature géographique et la comparabilité des régions entre les millésimes.

## 🧭 ARCHITECTURE DU PIPELINE

```mermaid
flowchart TD
    subgraph Sources["Sources publiques"]
        OM["OpenMedic"]
        FI["FINESS"]
        IN["INSEE / COG"]
    end
    subgraph Bruin["BRUIN — Orchestration, dépendances et Data Lineage"]
        A["Python Assets — téléchargement et ingestion"]
        B["BRONZE — GCS : fichiers bruts CSV / ZIP"]
        C["Polars Lazy API — validation, nettoyage, typage"]
        D["SILVER — GCS : Parquet partitionné"]
        E["BigQuery — chargement et staging"]
        F["Bruin SQL Assets — jointures, dimensions, faits"]
        G["GOLD — BigQuery Data Marts"]
        Q["Data Quality"]
        R["Incremental Load et Backfill"]
        A --> B --> C --> D --> E --> F --> G
        Q -.-> E
        Q -.-> G
        R -.-> F
        C --> X["GCS — lignes rejetées"]
    end
    OM --> A
    FI --> A
    IN --> A
    G --> H["Analyses SQL / Looker Studio (optionnel)"]

    classDef bruin fill:#6741d9,color:#fff,stroke:#4c1d95
    classDef bronze fill:#a65e2e,color:#fff,stroke:#81421d
    classDef silver fill:#cbd5e1,color:#172033,stroke:#64748b
    classDef gold fill:#eab308,color:#1f2937,stroke:#a16207
    class A,F bruin
    class B bronze
    class D,E silver
    class G gold
```

Bruin pilote les dépendances, les contrôles qualité, les chargements incrémentaux, les backfills et le lineage. Les fichiers sources sont conservés sans modification dans GCS ; les données préparées sont converties en Parquet et chargées dans BigQuery avant la modélisation analytique.

## 🔄 ÉTAPES DU PIPELINE

1. **Initialiser le projet Bruin**

   Installer Bruin CLI et l'extension VS Code. Configurer `pipeline.yml`, `.bruin.yml`, les environnements et les connexions GCP.
2. **Développer les assets d'ingestion Python**

   Télécharger automatiquement les fichiers OpenMedic, FINESS et INSEE. Identifier les versions, dates de publication et empreintes des fichiers.
3. **Construire la couche Bronze**

   Déposer les fichiers originaux dans GCS. Conserver les données sources sans modification et organiser le stockage par source et année.
4. **Contrôler et préparer les données avec Polars**

   Utiliser `scan_csv()`, les expressions Polars et le Lazy Engine. Contrôler les schémas, harmoniser les colonnes, gérer les valeurs manquantes et identifier les anomalies.
5. **Construire la couche Silver**

   Convertir les données en Parquet, les partitionner par année et les déposer dans GCS. Charger les fichiers préparés dans BigQuery avec des jobs de chargement.
6. **Développer les assets SQL Bruin**

   Construire les tables de staging, les dimensions, les tables de faits et les modèles intermédiaires.
7. **Mettre en place les chargements incrémentaux**

   Charger une nouvelle année sans reconstruire tout l'historique. Utiliser les stratégies `merge`, `delete+insert` ou `time_interval` selon les assets.
8. **Développer la couche Gold**

   Construire les Data Marts destinés aux analyses des remboursements de médicaments et des établissements de santé.
9. **Mettre en place la qualité des données**

   Configurer les tests natifs Bruin et développer des contrôles métier personnalisés en SQL.
10. **Tester les backfills et l'idempotence**

    Retraiter une année historique et vérifier qu'une deuxième exécution identique ne crée aucun doublon.
11. **Visualiser le Data Lineage**

    Vérifier les dépendances entre les assets et identifier les conséquences d'une erreur sur les traitements en aval.
12. **Industrialiser le pipeline**

    Configurer GitHub Actions, automatiser les validations et documenter les procédures d'exécution, de reprise et de déploiement.

## 🐍 COMPÉTENCES POLARS À DÉVELOPPER

Polars permet de mettre en pratique le traitement et l'optimisation des pipelines.

| Fonctionnalité   | Application                              |
| ---------------- | ---------------------------------------- |
| `scan_csv()`     | Lecture lazy des fichiers volumineux     |
| `select()`       | Sélection des variables utiles           |
| `with_columns()` | Création et transformation des variables |
| `cast()`         | Harmonisation des types                  |
| `filter()`       | Filtrage des anomalies                   |
| `group_by()`     | Agrégations et contrôles                 |
| `join()`         | Rapprochement avec les référentiels      |
| `unique()`       | Déduplication justifiée                  |
| `sink_parquet()` | Écriture optimisée en Parquet            |
| `explain()`      | Analyse du plan d'exécution              |
| Streaming engine | Réduction de la consommation mémoire     |

Prévoir également un benchmark comparant les performances du mode Eager et du mode Lazy sur un même traitement.

Indicateurs à mesurer : temps d'exécution, consommation mémoire, taille des fichiers et nombre de lignes traitées.

## 🗃️ MODÉLISATION BIGQUERY

Adopter un modèle dimensionnel avec une table de faits principale et plusieurs dimensions.

### Modèle en étoile conceptuel

```mermaid
flowchart TD
    DR["dim_drug"] --> F["fact_drug_reimbursements"]
    GE["dim_geography"] --> F
    AG["dim_age_group"] --> F
    SX["dim_sex"] --> F
    YR["dim_year"] --> F
    F --> M1["mart_annual_expenses"]
    F --> M2["mart_regional_health"]
    F --> M3["mart_drug_classes"]
    F --> M4["mart_demographics"]
    HF["dim_health_facility"] --> AF["Agrégation FINESS par territoire et période"]
    AF --> M2

    classDef fact fill:#2563eb,color:#fff,stroke:#1d4ed8
    classDef gold fill:#eab308,color:#1f2937,stroke:#a16207
    class F fact
    class M1,M2,M3,M4 gold
```

Modèle conceptuel à adapter au grain réel d'OpenMedic. Les dépenses et FINESS sont rapprochés après agrégation de chaque source au même niveau territorial et temporel, afin de préserver les montants.

| Table                      | Fonction                              |
| -------------------------- | ------------------------------------- |
| `fact_drug_reimbursements` | Remboursements de médicaments         |
| `dim_drug`                 | Médicaments et classes thérapeutiques |
| `dim_geography`            | Référentiel géographique              |
| `dim_age_group`            | Tranches d'âge                        |
| `dim_sex`                  | Catégories de sexe                    |
| `dim_year`                 | Années                                |
| `dim_health_facility`      | Établissements FINESS                 |
| `mart_regional_health`     | Indicateurs territoriaux consolidés   |

Les données FINESS devront être agrégées au niveau géographique approprié avant d'être rapprochées des dépenses OpenMedic. Une jointure directe entre les lignes de remboursements et chaque établissement multiplierait artificiellement les montants.

## 🧪 QUALITÉ DES DONNÉES AVEC BRUIN

Remplacer les tests dbt par les contrôles natifs de Bruin.

| Contrôle                 | Objectif                                                        |
| ------------------------ | --------------------------------------------------------------- |
| `not_null`               | Vérifier les variables obligatoires                             |
| `unique`                 | Vérifier l'unicité des clés                                     |
| `accepted_values`        | Contrôler les catégories autorisées                             |
| `positive`               | Contrôler les variables strictement positives lorsque pertinent |
| Custom SQL checks        | Vérifier les règles métier                                      |
| Referential integrity    | Vérifier les relations entre tables                             |
| Row count reconciliation | Comparer les volumes                                            |
| Schema validation        | Détecter les changements de structure                           |
| Idempotence check        | Vérifier l'absence de doublons après réexécution                |

Bruin permet de définir des contrôles bloquants et non bloquants. Un contrôle bloquant en échec empêche l'exécution des assets dépendants.

### Exemple d'asset SQL Bruin

```sql
/* @bruin

name: silver.dim_geography
type: bq.sql
description: Référentiel géographique harmonisé

depends:
  - bronze.cog

materialization:
  type: table
  strategy: create+replace

columns:
  - name: region_code
    type: STRING
    primary_key: true
    checks:
      - name: not_null
      - name: unique

  - name: region_name
    type: STRING
    checks:
      - name: not_null

@bruin */

SELECT DISTINCT
    region_code,
    region_name
FROM bronze.cog
```

Cet exemple illustre comment Bruin regroupe dans un même fichier la transformation SQL, les dépendances, la documentation, la matérialisation et les tests.

Les noms de colonnes sont des noms cibles proposés : ils devront être adaptés aux données réellement ingérées, et la table BigQuery `bronze.cog` devra être créée par l’asset de chargement correspondant.

## 🔁 CHARGEMENTS INCRÉMENTAUX ET BACKFILLS

Cette partie est indispensable pour dépasser le niveau d'un simple projet d'apprentissage.

### Simulation d'un chargement incrémental

| Période | Chargement initial | Nouvelle année | Backfill |
|---|---|---|---|
| 2021 | ✅ Chargée | Inchangée | Inchangée |
| 2022 | ✅ Chargée | Inchangée | 🔄 Retraitée |
| 2023 | ✅ Chargée | Inchangée | Inchangée |
| 2024 | Non chargée | ➕ Ajoutée | Inchangée |

Scénario illustratif : intégrer trois années, ajouter une quatrième année sans reconstruire l'historique, puis retraiter une année existante sans créer de doublons.

Compétences à mettre en pratique :

- `create+replace` : reconstruction complète d'une table.
- `append` : ajout de nouvelles lignes, notamment pour les journaux d'exécution.
- `merge` : insertion ou mise à jour selon une clé.
- `delete+insert` : remplacement des données correspondant à une période.
- `time_interval` : retraitement d'une fenêtre temporelle dans les assets SQL compatibles.
- Backfill : retraitement de données historiques.
- Idempotence : réexécution sans duplication ni modification injustifiée du résultat.

Attention : la stratégie `time_interval` est disponible pour les assets SQL BigQuery, mais pas pour la matérialisation native des assets Python de Bruin.

## 📊 ANALYSES À PRÉSENTER

- Évolution annuelle des remboursements de médicaments.
- Répartition des dépenses par territoire.
- Dépenses par tranche d'âge et sexe.
- Classes thérapeutiques les plus remboursées.
- Évolution de la consommation de médicaments.
- Dépenses remboursées par habitant.
- Répartition géographique des établissements de santé.
- Rapprochement descriptif entre dépenses et densité d'établissements.
- Évolution des volumes de données traités.
- Analyse des anomalies et des rejets.
- Comparaison des performances des traitements Polars.

Présenter deux ou trois constats métier chiffrés et deux ou trois constats techniques sur les performances du pipeline.

Pour les analyses historiques de FINESS, il faudra disposer de versions historiques du référentiel. Un fichier FINESS actuel ne permet pas de reconstituer à lui seul la situation des établissements pour chaque année passée.

## 📁 ORGANISATION DU DÉPÔT GIT

```text
01-openmedic-finess-pipeline/
│
├── README.md
├── .gitignore
├── .bruin.yml.example
├── .env.example
├── requirements.txt
│
├── pipeline.yml
│
├── assets/
│   │
│   ├── ingestion/
│   │   ├── download_openmedic.py
│   │   ├── download_finess.py
│   │   ├── download_cog.py
│   │   └── upload_raw_gcs.py
│   │
│   ├── preparation/
│   │   ├── prepare_openmedic.py
│   │   ├── prepare_finess.py
│   │   ├── prepare_cog.py
│   │   └── upload_parquet_gcs.py
│   │
│   ├── loading/
│   │   ├── load_openmedic.py
│   │   ├── load_finess.py
│   │   └── load_cog.py
│   │
│   ├── staging/
│   │   ├── stg_openmedic.sql
│   │   ├── stg_finess.sql
│   │   └── stg_geography.sql
│   │
│   ├── dimensions/
│   │   ├── dim_drug.sql
│   │   ├── dim_geography.sql
│   │   ├── dim_age_group.sql
│   │   ├── dim_sex.sql
│   │   ├── dim_year.sql
│   │   └── dim_health_facility.sql
│   │
│   ├── facts/
│   │   └── fact_drug_reimbursements.sql
│   │
│   ├── marts/
│   │   ├── mart_annual_expenses.sql
│   │   ├── mart_regional_health.sql
│   │   ├── mart_drug_classes.sql
│   │   └── mart_demographics.sql
│   │
│   └── monitoring/
│       ├── ingestion_audit.sql
│       └── data_quality_report.sql
│
├── src/
│   ├── config.py
│   ├── gcs_utils.py
│   ├── polars_utils.py
│   └── validation_utils.py
│
├── infrastructure/
│   ├── setup_gcp.sh
│   └── setup_bigquery.sql
│
├── tests/
│   ├── test_ingestion.py
│   ├── test_polars.py
│   └── test_idempotence.py
│
├── benchmarks/
│   └── polars_performance.py
│
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── data_quality.md
│   ├── source_and_license.md
│   ├── cost_management.md
│   └── runbook.md
│
└── .github/
    └── workflows/
        └── ci.yml
```

Les tests de qualité Bruin seront principalement intégrés aux définitions des assets. Le dossier `tests/` sera réservé aux tests Python et aux tests d'intégration complémentaires.

## ☁️ ORGANISATION DU STOCKAGE GCP

**Google Cloud Storage — Data Lake**

```text
gs://health-data-lake/
│
├── bronze/
│   ├── openmedic/
│   │   ├── year=2021/
│   │   ├── year=2022/
│   │   └── year=2023/
│   ├── finess/
│   └── cog/
│
├── silver/
│   ├── openmedic/
│   │   ├── year=2021/
│   │   ├── year=2022/
│   │   └── year=2023/
│   ├── finess/
│   └── cog/
│
├── rejected/
│   ├── openmedic/
│   └── finess/
│
└── metadata/
    └── ingestion_manifest/
```

**BigQuery — Data Warehouse**

```text
health-data-project/
├── bronze
├── silver
├── gold
└── monitoring
```

Utiliser le partitionnement annuel des tables de faits lorsque le type de colonne le permet et le clustering sur les variables fréquemment utilisées dans les requêtes.

## 🔐 SÉCURITÉ

- Ne jamais committer les identifiants GCP.
- Utiliser Application Default Credentials en développement local.
- Configurer les connexions dans `.bruin.yml`.
- Fournir un fichier `.bruin.yml.example` sans secret.
- Appliquer le principe du moindre privilège avec IAM.
- Utiliser Workload Identity Federation pour les accès GitHub Actions à GCP, si nécessaire.
- Séparer les environnements de développement et de production.
- Ne manipuler que des données publiques dans le cadre du projet.

## 💰 GESTION DES COÛTS GCP

- Commencer avec un échantillon de données.
- Utiliser Parquet pour réduire le volume de stockage.
- Partitionner et clusteriser les tables BigQuery.
- Éviter les reconstructions complètes inutiles.
- Éviter les requêtes `SELECT *` sur les tables volumineuses.
- Configurer des alertes budgétaires GCP.
- Contrôler le volume de données analysé par les requêtes.
- Documenter les coûts réels du pipeline.
- Supprimer les ressources temporaires inutilisées.

Les alertes budgétaires ne constituent pas un plafond automatique de dépenses.

## ⚙️ CI/CD ET INDUSTRIALISATION

```mermaid
flowchart TD
    A["Git commit / Pull Request"] --> B["GitHub Actions"]
    B --> C["Tests Python — pytest"]
    C --> D["Validation — bruin validate"]
    D --> E{"Contrôles réussis ?"}
    E -->|Oui| F["Exécution en développement"]
    E -->|Non| G["Correction du code"]
    G --> A
    F --> H["Tests d'intégration"]
    H --> I{"Validation avant production ?"}
    I -->|Oui| J["Déploiement contrôlé"]
    I -->|Non| G

    classDef ci fill:#2088ff,color:#fff,stroke:#1757a6
    classDef bruin fill:#6741d9,color:#fff,stroke:#4c1d95
    classDef ok fill:#15803d,color:#fff,stroke:#166534
    classDef error fill:#dc2626,color:#fff,stroke:#991b1b
    class B ci
    class D bruin
    class J ok
    class G error
```

L'objectif est de garantir que chaque modification du pipeline est contrôlée avant son intégration.

Pour la planification automatique des exécutions, prévoir GitHub Actions avec une planification adaptée, un ordonnanceur externe ou Bruin Cloud. Bruin CLI seul n'est pas un service d'ordonnancement permanent.

## 🖥️ COMMANDES BRUIN À MAÎTRISER

Initialisation du projet :

```bash
bruin init
```

Validation du pipeline :

```bash
bruin validate .
```

Exécution du pipeline :

```bash
bruin run .
```

Reconstruction complète :

```bash
bruin run --full-refresh .
```

Retraitement d'une période historique :

```bash
bruin run \
  --start-date 2022-01-01 \
  --end-date 2022-12-31 .
```

Exécution dans un environnement spécifique :

```bash
bruin run --environment dev .
```

Exécution avec les assets dépendants :

```bash
bruin run --downstream assets/staging/stg_openmedic.sql
```

Commandes à confirmer avec la version de Bruin installée (`bruin --help` et `bruin run --help`). Le backfill nécessite également que les assets exploitent correctement les paramètres temporels.

## 📅 PROGRAMME DE RÉALISATION DU PROJET

Durée indicative : six semaines, compatible avec une activité professionnelle en parallèle.

### Progression du projet

24 objectifs à suivre en cochant les tâches au fil de la réalisation.

#### Semaine 1 — Fondamentaux Bruin

- [ ] Installation et configuration
- [ ] Python, SQL et YAML Assets
- [ ] Connexions GCP
- [ ] Premier pipeline fonctionnel

#### Semaine 2 — Ingestion

- [ ] Téléchargement des sources
- [ ] Création du Data Lake GCS
- [ ] Construction de la couche Bronze
- [ ] Métadonnées d'ingestion

#### Semaine 3 — Polars

- [ ] Lazy API et nettoyage
- [ ] Validation des schémas
- [ ] Conversion Parquet
- [ ] Benchmark des performances

#### Semaine 4 — BigQuery et SQL

- [ ] Chargement dans BigQuery
- [ ] Construction Silver et Gold
- [ ] Modélisation dimensionnelle
- [ ] Création des Data Marts

#### Semaine 5 — Bruin avancé

- [ ] Data Quality
- [ ] Chargements incrémentaux
- [ ] Backfills et idempotence
- [ ] Lineage et environnements

#### Semaine 6 — Industrialisation

- [ ] GitHub Actions et tests
- [ ] Gestion des coûts et des erreurs
- [ ] Documentation du projet
- [ ] Publication du portfolio

## ✅ LIVRABLES PORTFOLIO

- [ ] Pipeline Bruin complet et reproductible.
- [ ] Assets Python, SQL et YAML.
- [ ] Scripts de traitement Polars optimisés.
- [ ] Data Lake Google Cloud Storage.
- [ ] Data Warehouse BigQuery.
- [ ] Modèle dimensionnel.
- [ ] Chargements incrémentaux et backfills fonctionnels.
- [ ] Tests de qualité natifs Bruin.
- [ ] Diagramme de Data Lineage.
- [ ] Benchmark des performances Polars.
- [ ] Workflow CI/CD GitHub Actions.
- [ ] Rapport de suivi des anomalies.
- [ ] Dictionnaire des données.
- [ ] Documentation de l'architecture.
- [ ] Documentation des coûts cloud.
- [ ] Captures d'écran des exécutions Bruin et BigQuery.
- [ ] README professionnel, idéalement en anglais.

## 📚 RESSOURCES OFFICIELLES BRUIN

| Documentation   | Lien                                                                                                           |
| --------------- | -------------------------------------------------------------------------------------------------------------- |
| Bruin CLI       | [Documentation générale](https://getbruin.com/docs/bruin/)                              |
| Python Assets   | [Cours et documentation](https://getbruin.com/docs/bruin/assets/python.html)            |
| BigQuery        | [Intégration BigQuery](https://getbruin.com/docs/bruin/platforms/bigquery)              |
| Materialization | [Stratégies de chargement](https://getbruin.com/docs/bruin/assets/materialization.html) |
| Data Quality    | [Contrôles de qualité](https://getbruin.com/docs/bruin/quality/overview.html)           |
| Bruin Academy   | [Formation Bruin](https://getbruin.com/learn/)                                          |

## Évaluation indicative du projet

Évaluation pédagogique indicative du potentiel du projet, sous réserve de l'implémentation et des tests effectifs des fonctionnalités prévues.

| Critère | Note indicative |
|---|---:|
| Maîtrise de Bruin | 10/10 |
| Développement des compétences Polars | 9,5/10 |
| Pertinence Data Engineer GCP | 9,5/10 |
| Valorisation de l'expérience santé | 10/10 |
| Industrialisation des pipelines | 9/10 |
| Pertinence portfolio | 9,5/10 |
| **Potentiel global (estimation initiale)** | **19,2/20** |

Ces notes sont des appréciations pédagogiques, et non des résultats de tests ou une évaluation indépendante.

## Complémentarité avec le programme d'apprentissage

Ce projet s'inscrit dans un parcours de spécialisation Data Engineering GCP.

| Projet                      | Compétence dominante                               |
| --------------------------- | -------------------------------------------------- |
| Data Engineering Zoomcamp   | Fondamentaux Data Engineering                      |
| Projet Spark                | Calcul distribué et PySpark                        |
| **OpenMedic × FINESS**      | **Bruin, Polars, BigQuery et qualité des données** |
| Projet GCP Batch            | Services cloud natifs et architecture batch        |
| Projet GCP Streaming        | Traitement de données en temps réel                |
| LLM Zoomcamp                | LLM et applications IA                             |
| GCP Generative AI           | Développement IA sur Google Cloud                  |
| GCP Production Ready Agents | Industrialisation des agents IA                    |

Ces projets sont complémentaires et démontrent des compétences distinctes.

## Valorisation du projet sur le CV

Une fois le projet terminé, il pourra être présenté de cette manière :

**OpenMedic × FINESS — End-to-End Healthcare Data Pipeline**

- Développement d'un pipeline batch multi-sources avec Bruin, Python et Polars.
- Construction d'une architecture Medallion sur Google Cloud Storage et BigQuery.
- Implémentation de chargements incrémentaux, de backfills et de contrôles de qualité automatisés.
- Modélisation dimensionnelle, Data Lineage et industrialisation CI/CD avec GitHub Actions.
- Optimisation des traitements de données volumineuses avec Polars Lazy API et Parquet.

Ajouter ensuite les volumes réellement traités, les gains de performances mesurés et le nombre de contrôles automatisés.

**Périmètre retenu :** ce projet est consacré à l'apprentissage approfondi de Bruin et Polars. Airflow, dbt et Spark sont volontairement exclus et seront valorisés dans d'autres projets. Il s'agit de renforcer les compétences GCP en s'appuyant sur une connaissance professionnelle des données de santé.

Les choix d'architecture, la durée de six semaines et les noms des tables sont indicatifs. Le pipeline n'a pas encore été exécuté et les schémas réels des fichiers sources devront être vérifiés avant son développement.
