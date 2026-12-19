# VERSION COMPLÈTE — PROJETS SYNTHEA SUR GOOGLE CLOUD

Les deux projets couvrent les volets **batch** et **streaming** du parcours Google Cloud Data Engineer.

**Données retenues :** dossiers médicaux synthétiques générés par Synthea. Ils ne décrivent pas de vrais patients et ne doivent pas servir à tirer des conclusions médicales sur une population réelle.

**À noter :** Cloud Composer, Dataproc, Dataflow, Pub/Sub, BigQuery et Cloud Storage sont au cœur des projets. **Dataform** complète le pipeline batch pour les transformations SQL et les assertions. Le streaming est un rejeu simulé à partir de fichiers, et non un flux médical en temps réel.

---

# 📋 PROJET 1 — PIPELINE BATCH

## 🏥 Synthea Batch Pipeline — Cloud Composer, Dataproc, PySpark, GCS, BigQuery et Dataform

📂 **Dépôt :** `DEHUB/01-synthea-gcp-batch-pipeline/`  
☁️ **Projet GCP :** `note` — ton projet Google Cloud principal  
🎯 **Objectif :** construire un pipeline batch reproductible pour traiter et analyser des données synthétiques.  
🧰 **Technologies :** Cloud Composer (Apache Airflow), Dataproc Serverless, PySpark, Cloud Storage, BigQuery et Dataform.

## 💡 Pitch recruteur

> « J’ai construit un pipeline batch à partir de dossiers médicaux synthétiques Synthea. Cloud Composer orchestre les étapes, Dataproc Serverless exécute les transformations PySpark et Cloud Storage conserve les fichiers bruts et préparés. Les données sont chargées dans BigQuery, où Dataform gère les modèles SQL, leurs dépendances et les assertions de qualité. »

## 🎓 Lien avec le parcours Data Engineer

Ce projet met en pratique les compétences de **pipeline batch sur Google Cloud** : stockage des fichiers dans Cloud Storage, traitement avec Spark sur Dataproc et analyse dans BigQuery.

Cloud Composer orchestre les tâches du pipeline avec Apache Airflow. Dataform permet de gérer les transformations SQL, leurs dépendances et les contrôles de qualité exécutés dans BigQuery.

## 🧭 Architecture

```text
Fichiers CSV Synthea
        ↓
Cloud Storage — zone raw
        ↓
Cloud Composer — orchestration du DAG
        ↓
Dataproc Serverless — traitements PySpark
        ↓
Cloud Storage — données préparées en Parquet
        ↓
BigQuery — tables de staging
        ↓
Dataform — transformations SQL et assertions
        ↓
BigQuery — tables analytiques
```

## 📥 Données à récupérer

Synthea produit des dossiers médicaux **synthétiques**. Les fichiers, formats et colonnes disponibles dépendent du jeu choisi.

Pour commencer :

☐ Télécharger un petit jeu d’exemple Synthea au format CSV.  
☐ Examiner les fichiers, leurs colonnes et leurs relations.  
☐ Noter le jeu utilisé, sa taille, sa version et sa date de téléchargement.  
☐ Vérifier les en-têtes des fichiers avant de définir les schémas.  
☐ Déposer les fichiers bruts dans un bucket GCS.

Sources :

• Téléchargements Synthea : https://synthetichealth.github.io/downloads.html  
• Projet Synthea sur GitHub : https://github.com/synthetichealth/synthea

## 🔄 Étapes du pipeline

1. Télécharger un jeu Synthea et examiner ses fichiers, colonnes et formats.
2. Déposer les fichiers sources dans la zone `raw/` de Cloud Storage.
3. Déclencher le DAG Cloud Composer.
4. Exécuter les traitements PySpark sur Dataproc Serverless.
5. Contrôler les schémas, les types, les doublons et les valeurs manquantes.
6. Écrire les données préparées au format Parquet dans la zone `curated/` de GCS.
7. Charger les données préparées dans les tables de staging BigQuery.
8. Déclencher le workflow Dataform pour créer les tables analytiques et exécuter les assertions.
9. Comparer les volumes en entrée, en sortie et dans les rejets.

## 📊 Analyses à présenter

À confirmer selon les fichiers et champs du jeu téléchargé :

• Nombre de patients synthétiques et de ressources par type.  
• Rencontres médicales par période ou par type.  
• Répartition des conditions, traitements ou procédures présents dans les fichiers.  
• Valeurs manquantes et doublons détectés.  
• Volumes avant et après transformation.  
• Lignes rejetées et erreurs rencontrées.

⚠️ Les résultats servent à démontrer le pipeline et ne décrivent pas une population réelle.

## 🧪 Contrôles qualité

☐ Vérifier les schémas et les types des fichiers.  
☐ Documenter le grain de chaque fichier et les clés de liaison.  
☐ Tester l’unicité des clés uniquement lorsqu’elle est justifiée.  
☐ Comparer les volumes entre les étapes.  
☐ Documenter les valeurs manquantes et les lignes rejetées.  
☐ Ajouter des assertions Dataform adaptées aux tables produites.

## 🔐 Configuration et sécurité

Avant l’exécution, configurer le projet GCP, les régions, les buckets, les datasets BigQuery et les permissions nécessaires.

Ne jamais committer de clés de compte de service, de secrets, de fichiers d’identifiants ou de données privées. Utiliser un fichier `.env.example` pour documenter les variables attendues, sans valeurs sensibles.

## 📁 Organisation du dépôt

```text
01-synthea-gcp-batch-pipeline/
├── README.md
├── .gitignore
├── .env.example
├── composer/
│   └── dags/
│       └── synthea_batch_pipeline.py
├── spark/
│   └── jobs/
│       ├── prepare_patients.py
│       ├── prepare_clinical_data.py
│       └── run_quality_checks.py
├── dataform/
│   ├── workflow_settings.yaml
│   ├── definitions/
│   │   ├── sources/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   └── includes/
├── tests/
└── docs/
    ├── architecture.md
    ├── data_dictionary.md
    └── dataset_limitations.md
```

## ✅ Livrables portfolio

☐ DAG Cloud Composer exécutable.  
☐ Jobs PySpark et tests.  
☐ Données préparées dans GCS et BigQuery.  
☐ Modèles et assertions Dataform.  
☐ README décrivant l’architecture, les données et les limites.  
☐ Dictionnaire de données et description des relations entre fichiers.  
☐ Résultats des contrôles qualité.  
☐ Exemples de tables et de requêtes BigQuery.  
☐ Captures du DAG Composer et du workflow Dataform, sans secrets.

## 📌 Positionnement et coûts

Ce projet met en avant **Cloud Composer, Dataproc/PySpark, GCS, BigQuery et Dataform**. Pour un petit jeu Synthea, Composer et Dataproc peuvent être disproportionnés par rapport au volume. Ils restent utiles pour pratiquer les services Google Cloud et présenter les choix d’architecture.

Surveille les coûts et arrête ou supprime les ressources managées après les essais.

---

# 📋 PROJET 2 — PIPELINE STREAMING

## 📡 Synthea Streaming Pipeline — Pub/Sub, Dataflow, Apache Beam et BigQuery

📂 **Dépôt :** `DEHUB/02-synthea-gcp-streaming-pipeline/`  
☁️ **Projet GCP :** `note` — ton projet Google Cloud principal  
🎯 **Objectif :** simuler l’arrivée progressive d’événements synthétiques et les traiter avec Dataflow.  
🧰 **Technologies :** Pub/Sub, Dataflow, Apache Beam et BigQuery.  
🧰 **Extension facultative :** Dataform pour des transformations SQL ou des contrôles analytiques complémentaires.

## 💡 Pitch recruteur

> « J’ai construit une démonstration de pipeline streaming à partir de données synthétiques Synthea. Un générateur rejoue progressivement les enregistrements dans Pub/Sub. Dataflow les valide et les transforme avant de les écrire dans BigQuery. J’ai suivi les volumes reçus, traités et rejetés, ainsi que les erreurs de validation. »

## 🎓 Lien avec le parcours Data Engineer

Ce projet met en pratique les principes d’un pipeline streaming sur Google Cloud : Pub/Sub pour l’ingestion, Dataflow et Apache Beam pour le traitement, puis BigQuery pour le stockage et l’analyse.

Il complète le projet batch en montrant un mode de traitement différent. Les événements sont toutefois issus d’un rejeu de fichiers et ne proviennent pas d’une source médicale en temps réel.

## 🧭 Architecture

```text
Fichiers Synthea
        ↓
Générateur — rejeu progressif
        ↓
Pub/Sub — réception des messages
        ↓
Dataflow / Apache Beam — validation et transformation
        ↓
 ┌─────────────────────┴─────────────────────┐
 ↓                                           ↓
BigQuery — événements valides       Messages rejetés / erreurs
        ↓
Requêtes et tableaux de bord
```

📌 Si le générateur lit des fichiers Synthea et publie leurs lignes progressivement, il s’agit d’un **rejeu simulé**, pas d’un flux d’événements médicaux en temps réel.

## 📨 Données et événements

Le format des événements doit être défini à partir des colonnes réellement présentes dans le jeu Synthea choisi.

Champs possibles, selon les données disponibles :

• Identifiant synthétique du patient.  
• Type d’événement ou de ressource.  
• Date ou période de l’événement.  
• Diagnostic, traitement ou procédure, si présent dans le jeu.  
• Métadonnées de rejeu, comme l’heure d’envoi ou l’identifiant du lot.

Ne crée pas de champs cliniques qui ne sont pas présents dans les données. Documente le format JSON et fais-le correspondre au schéma BigQuery.

## 🔄 Étapes du pipeline

1. Choisir un jeu Synthea et examiner son schéma.
2. Définir un format de message JSON à partir des champs disponibles.
3. Créer un générateur qui publie progressivement les enregistrements dans Pub/Sub.
4. Ajouter des cas de test : champs manquants, formats invalides et doublons.
5. Traiter les messages avec Dataflow et Apache Beam.
6. Valider les champs obligatoires, les types, les dates et les formats.
7. Écrire les événements valides dans BigQuery.
8. Séparer ou signaler les messages invalides.
9. Comparer les volumes sources, publiés, traités et rejetés.
10. Tester les erreurs et la reprise du traitement.

## 📊 Analyses à présenter

• Événements reçus, traités et rejetés.  
• Événements par type ou période, selon les champs disponibles.  
• Erreurs de validation les plus fréquentes.  
• Doublons détectés.  
• Délai observé pendant le rejeu.  
• Débit de rejeu, hypothèses et limites de la démonstration.

⚠️ Le délai observé correspond à la simulation, pas à la latence d’un système réel.

## 🧪 Qualité et fiabilité

☐ Vérifier les champs obligatoires et leurs types.  
☐ Tester les messages mal formés et les doublons.  
☐ Documenter le traitement des messages invalides.  
☐ Comparer les volumes source, publiés, traités et rejetés.  
☐ Documenter la vitesse de rejeu et les hypothèses de coût.  
☐ Ne pas présenter le rejeu comme un flux clinique réel.

## 🔐 Sécurité

Ne pas inclure de secrets, de clés de compte de service ou de fichiers d’identifiants dans le dépôt. Utiliser un fichier `.env.example` pour documenter les variables de configuration, sans valeurs sensibles.

## 📁 Organisation du dépôt

```text
02-synthea-gcp-streaming-pipeline/
├── README.md
├── .gitignore
├── .env.example
├── generator/
│   └── replay_synthea.py
├── dataflow/
│   ├── pipeline/
│   └── tests/
├── dataform/                 # extension facultative
│   ├── workflow_settings.yaml
│   └── definitions/
├── docs/
│   ├── architecture.md
│   ├── message_schema.md
│   └── replay_and_limitations.md
└── tests/
```

## ✅ Livrables portfolio

☐ Générateur de rejeu.  
☐ Pipeline Dataflow/Apache Beam et tests.  
☐ Schéma des messages documenté.  
☐ Tables BigQuery et résultats de validation.  
☐ Comparaison des volumes publiés, traités et rejetés.  
☐ README précisant que le flux est simulé à partir de données Synthea.  
☐ Documentation des erreurs, doublons, reprises et limites.  
☐ Captures ou journaux de démonstration, sans secrets ni données sensibles.

## 📌 Positionnement

Le projet batch met l’accent sur **Cloud Composer, Dataproc/PySpark, GCS, BigQuery et Dataform**. Le projet streaming complète le parcours avec **Pub/Sub, Dataflow/Apache Beam et BigQuery**. Il simule l’arrivée progressive de données Synthea plutôt qu’un flux médical en temps réel.
