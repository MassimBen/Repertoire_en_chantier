# SYNTHEA — Projets Data Engineering sur Google Cloud

> **Statut : projets portfolio à réaliser.** Les architectures, tests, indicateurs et livrables ci-dessous constituent des objectifs. Aucun déploiement, résultat de benchmark ni contrôle réussi n'est revendiqué à ce stade.

## Objectif du parcours

Mettre en pratique les deux parties de l'apprentissage Professional Data Engineer sur Google Skills Boost, après le projet OpenDAMIR :

1. Partie 1 — services GCP pour le batch → projet Synthea Batch.
2. Partie 2 — services GCP pour le streaming → projet Synthea Streaming.

Le projet OpenMedic × FINESS avec Bruin reste indépendant et sera réalisé après l'apprentissage de Bruin, ultérieurement.

Synthea génère des dossiers médicaux **synthétiques**. Aucun dossier de patient réel n'est utilisé. Les indicateurs cliniques sont uniquement démonstratifs : ils ne permettent aucune conclusion médicale ou épidémiologique sur une population réelle.

Sources :
- [Téléchargements Synthea](https://synthetichealth.github.io/downloads.html)
- [Code source Synthea](https://github.com/synthetichealth/synthea)

Les noms des tables, seuils et paramètres qui suivent sont des propositions à adapter aux fichiers effectivement téléchargés, aux régions GCP disponibles et au budget.

---

# PROJET 1 — SYNTHEA BATCH PIPELINE

## 1. Informations générales

| Élément | Choix |
|---|---|
| Dépôt | `DEHUB/01-synthea-gcp-batch-pipeline/` |
| Projet GCP | `note` (remplacer par l'identifiant réel) |
| Orchestration | Cloud Composer / Apache Airflow |
| Traitement | Dataproc Serverless / PySpark |
| Stockage | Cloud Storage (CSV brut, Parquet préparé) |
| Data Warehouse | BigQuery |
| Modélisation SQL et qualité | Dataform |
| Infrastructure et déploiement | Terraform et GitHub Actions |
| Tests | pytest, tests PySpark, tests du DAG et assertions Dataform |
| Observabilité | Cloud Logging, Cloud Monitoring, tables d'audit |

### Pitch recruteur — après réalisation

« J'ai construit un pipeline batch sur Google Cloud à partir de dossiers médicaux synthétiques Synthea. Cloud Composer orchestre les chargements, Dataproc Serverless prépare les fichiers avec PySpark et Cloud Storage conserve les sources et les données Parquet. BigQuery héberge les tables de staging et Dataform produit les modèles analytiques avec leurs assertions. Terraform et GitHub Actions rendent l'infrastructure et les déploiements reproductibles. J'ai testé l'incrémental, l'idempotence, la reprise sur erreur et mesuré les coûts et performances. »

Adapter ce pitch aux fonctions réellement démontrées.

## 2. Périmètre des données

Commencer avec un petit jeu CSV, puis augmenter progressivement la volumétrie. Générer éventuellement des données supplémentaires avec Synthea, en enregistrant la version, les paramètres de génération et la graine lorsque disponible.

| Fichier potentiel | Grain à confirmer | Utilisation |
|---|---|---|
| patients.csv | Un patient synthétique | Dimension patient |
| encounters.csv | Une rencontre médicale | Fait des rencontres |
| conditions.csv | Un diagnostic ou une condition enregistrée | Analyse des conditions |
| medications.csv | Un enregistrement médicamenteux | Analyse des traitements |
| procedures.csv | Un acte ou une procédure | Analyse des actes |
| organizations.csv | Une organisation | Dimension organisation, si disponible |
| providers.csv | Un professionnel synthétique | Dimension professionnel, si disponible |

- [ ] Inspecter en-têtes, types, clés, relations, dates, unités et fichiers réellement disponibles.
- [ ] Documenter le grain avant de définir des contraintes d'unicité.
- [ ] Ne pas supposer que chaque fichier possède un identifiant unique. Définir une clé technique avec règles explicites si nécessaire.
- [ ] Comparer les volumes (octets compressés/décompressés, lignes et nombre de patients).

Au départ, limiter le MVP à patients, encounters et conditions. Ajouter medications, procedures et référentiels seulement après validation du pipeline initial.

## 3. Architecture

```mermaid
flowchart TD
    S["Synthea CSV — lot versionné"] --> R["GCS — raw immuable"]
    R --> P["Dataproc Serverless — PySpark"]
    P --> C["GCS — curated Parquet"]
    P --> Q["GCS — rejets et audit"]
    C --> B["BigQuery — staging"]
    B --> D["Dataform — SQL et assertions"]
    D --> M["BigQuery — marts"]
    M --> V["Requêtes / Looker Studio facultatif"]
    A["Cloud Composer — DAG Airflow"] -.-> R
    A -.-> P
    A -.-> B
    A -.-> D
    A -.-> U["Audit / contrôle de publication"]
    G["GitHub Actions — CI/CD"] -.-> T["Terraform — ressources GCP"]
    G -.-> A
    G -.-> P
    G -.-> D
    L["Cloud Logging et Monitoring"] -.-> A
    L -.-> P
    L -.-> D
```

Cloud Composer est le plan de contrôle : il déclenche et surveille les tâches. Les données ne transitent pas par le scheduler Airflow, et les fichiers volumineux ne sont pas chargés dans les XCom.

- GCS raw : `raw/source=synthea/batch_id=.../file.csv` (original, manifeste, empreinte SHA-256).
- GCS curated : `curated/resource=.../batch_id=.../` (Parquet).
- GCS quarantine : lignes en erreur, code de rejet, référence source, identifiant de lot.
- BigQuery : datasets distincts `synthea_batch_staging`, `synthea_batch_mart`, `synthea_batch_audit` (préfixes d'environnement si nécessaire).

## 4. Ingestion, traitements et orchestration

### DAG cible

```text
validate_parameters
    -> ingest_or_check_source
    -> validate_manifest
    -> submit_dataproc_batch
    -> validate_spark_outputs
    -> load_bigquery_staging
    -> compile_dataform
    -> run_dataform_and_wait
    -> check_assertions
    -> reconcile_and_publish
    -> finalize_audit
```

Ajouter une tâche d'audit des échecs qui s'exécute même si une tâche amont échoue, sans masquer le statut d'échec du DAG.

- [ ] Paramétrer le DAG : environnement, URI du lot, batch_id, mode full/incremental/backfill, fenêtre si justifiée.
- [ ] Télécharger ou récupérer un lot autorisé par une tâche Python légère ; pour le MVP, un dépôt GCS manuel documenté est acceptable.
- [ ] Vérifier présence et empreintes des fichiers, puis enregistrer leur version et leur taille dans le manifeste.
- [ ] Soumettre un job Dataproc Serverless (opérateur Airflow Google adapté, par exemple `DataprocCreateBatchOperator`).
- [ ] Exécuter PySpark avec schémas explicites, conversions de types, normalisation des dates, préservation des identifiants textuels, contrôles et séparation des rejets.
- [ ] Produire les fichiers Parquet, éviter les partitions trop petites et dimensionner le job à partir de mesures.
- [ ] Charger d'abord dans des tables de travail/lot BigQuery, vérifier les nombres de lignes et appliquer la stratégie de merge ou de remplacement retenue.
- [ ] Soumettre la compilation Dataform correspondant au commit déployé ; lancer le workflow et attendre son état final.
- [ ] Vérifier les assertions et réconcilier les volumes avant de marquer le lot comme publié.
- [ ] Configurer retries bornés, délai maximal, limitation de concurrence et alertes ; ne pas réessayer indéfiniment une erreur de schéma.

Ne pas publier d'outputs consommés comme « validés » tant que les contrôles ne sont pas passés. Pour le MVP, utiliser un dataset de travail isolé et un registre de publication ; en extension, exposer des vues vers la dernière version validée. Un échec Dataform n'annule pas automatiquement les écritures déjà effectuées.

## 5. Incrémental, backfill, idempotence et schéma

Synthea fournit des instantanés synthétiques, pas un flux naturel de changements. Construire un scénario d'incrémental documenté avec des lots distincts d'enregistrements d'un même jeu (ou jeux générés avec des identifiants compatibles). Ne pas prétendre avoir des mises à jour réelles.

| Scénario | Stratégie |
|---|---|
| Initial | Charger un instantané de référence |
| Nouveau lot | Ajouter/mettre à jour uniquement les clés et fenêtres concernées |
| Même lot rejoué | Même empreinte : ignorer si succès vérifié, ou retraiter sans doublon si reprise |
| Lot corrigé | Nouvelle version : conserver le raw précédent et remplacer ou fusionner explicitement les données touchées |
| Backfill | Passer un identifiant de lot ou une période définie en paramètre, sans relancer tout l'historique |
| Changement de schéma | Détecter, refuser les changements incompatibles et documenter une migration validée |

Manifeste durable : batch_id, source_uri, checksum, schema_version, start/end_time, status, rows_read, rows_valid, rows_rejected, attempt, code_version. Empêcher deux exécutions concurrentes sur le même lot ; n'enregistrer le succès qu'après validation. Définir la politique de suppression (pas de suppression implicite à partir d'une source partielle).

## 6. Modélisation BigQuery et Dataform

- Staging : tables typées et normalisées, au grain de chaque ressource.
- Intermediate : jointures patient/rencontres/conditions, contrôle des cardinalités et de l'intégrité.
- Marts : dimensions patient, organisation et professionnel si justifiées ; faits rencontres, conditions et autres ressources retenues.
- Partitionner les grandes tables de faits sur une date d'événement pertinente ; clustering sur des colonnes réellement utilisées par les requêtes. Les dates nulles et corrections tardives doivent être prises en compte.
- Déclarer les sources BigQuery dans Dataform, utiliser les références entre modèles, documenter les descriptions de colonnes.
- Utiliser des assertions `nonNull`, `uniqueKey`, conditions métier et assertions SQL de relations (orphelins).
- Pour un modèle incrémental, définir une clé de fusion vérifiée et une stratégie de filtre qui inclut les corrections anciennes ; pas de simple MAX(date) qui ignorerait les données tardives.

### Analyses à présenter

- Patients synthétiques distincts et volumes par ressource.
- Rencontres par période ou catégorie ; conditions et actes selon les colonnes disponibles.
- Qualité : rejets, valeurs absentes, doublons, relations orphelines.
- Éviter les doubles comptes liés aux tables de faits de grains différents.
- Présenter les indicateurs comme une démonstration technique sur données artificielles.

## 7. Tests et critères d'acceptation

| Test | Critère cible |
|---|---|
| Chargement initial | Tous les fichiers attendus sont recensés et traités |
| Contrôle des volumes | Entrées = enregistrements valides + rejets + doublons exclus, selon catégories disjointes documentées |
| Rejeu identique | Nombre de lignes et agrégats clés inchangés ; aucune duplication |
| Incrémental | Seul le lot ciblé est mis à jour |
| Backfill/correction | Les clés ou partitions non concernées ne changent pas |
| Contrat de schéma | Colonne manquante ou type incompatible détecté |
| Relations | Orphelins détectés et traités selon règles |
| Panne simulée | Reprise contrôlée, pas de publication si test critique échoué |
| Assertions | Réussite des assertions bloquantes avant publication |

Tests unitaires locaux PySpark avec petits fixtures ; tests d'import du DAG sans cloud ; tests d'intégration dans un dataset de développement isolé. Ne fixer un objectif de temps ou de coût qu'après mesure du premier traitement complet.

## 8. Observabilité et benchmark

- Cloud Logging : journaux structurés (batch_id, task_id, status, durée, counts), sans enregistrer inutilement les contenus médicaux synthétiques.
- Cloud Monitoring : erreurs d'exécution, durée des jobs, alertes d'échec ; tableau de suivi des lots dans BigQuery.
- Mesurer la durée de bout en bout, le temps Spark, le nombre de lignes, les octets lus et le coût estimé/observé selon les outils disponibles.
- Comparer trois tailles de lots croissantes, répéter les tests dans des conditions documentées ; comparer éventuellement à une approche simple BigQuery/Python pour justifier Spark.
- Tracer séparément le temps de démarrage des services, la préparation et le chargement.

## 9. Structure du dépôt

```text
01-synthea-gcp-batch-pipeline/
├── README.md
├── .gitignore
├── .env.example
├── requirements.txt
├── composer/dags/synthea_batch_pipeline.py
├── ingestion/
│   ├── fetch_synthea.py
│   └── manifest.py
├── spark/jobs/
│   ├── prepare_patients.py
│   ├── prepare_clinical_data.py
│   └── run_quality_checks.py
├── dataform/
│   ├── workflow_settings.yaml
│   ├── definitions/{sources,staging,intermediate,marts,assertions}/
│   └── includes/
├── terraform/
├── .github/workflows/{ci.yml,cd-dev.yml}
├── tests/{unit,integration,fixtures}/
└── docs/{architecture,data_dictionary,dataset_limitations,runbook,benchmark}.md
```

## 10. Livrables portfolio

- [ ] DAG Airflow exécuté avec succès ; logs et captures assainis.
- [ ] Jobs PySpark, Parquet, tables BigQuery, modèles SQLX et assertions Dataform.
- [ ] Manifeste, tests d'incrémental/rejeu/backfill, rapport qualité et documentation.
- [ ] Terraform, workflows CI/CD, versions des dépendances verrouillées.
- [ ] Benchmark chiffré réel, limites de l'architecture et budget observé.
- [ ] Requêtes de démonstration et éventuellement un tableau de bord Looker Studio.

---

# PROJET 2 — SYNTHEA STREAMING PIPELINE

## 1. Informations générales

| Élément | Choix |
|---|---|
| Dépôt | `DEHUB/02-synthea-gcp-streaming-pipeline/` |
| Projet GCP | `note` (remplacer par l'identifiant réel) |
| Producteur | Python — rejeu contrôlé de Synthea |
| Ingestion | Pub/Sub |
| Traitement | Dataflow / Apache Beam Python |
| Stockage | BigQuery ; GCS pour staging, artefacts ou archivage si utile |
| Rejets | Sorties séparées vers BigQuery et/ou topic Pub/Sub dédié |
| Infrastructure / CI/CD | Terraform et GitHub Actions ; Flex Template en extension |
| Observabilité | Cloud Monitoring, Cloud Logging, métriques Beam |
| Tests | pytest, Beam DirectRunner, TestStream, intégration GCP |
| Extension SQL | Dataform facultatif |

Le flux est simulé par rejeu de fichiers ; ce n'est pas une connexion à un établissement de santé en temps réel.

### Pitch recruteur — après réalisation

« J'ai simulé l'arrivée continue d'événements Synthea avec un producteur Python et Pub/Sub. Un pipeline Apache Beam exécuté sur Dataflow traite, valide et déduplique les événements, gère les retards et calcule des agrégats temporels avant leur stockage dans BigQuery. J'ai testé les pannes, les messages invalides et le rejeu, et mesuré la latence et le débit. Terraform et GitHub Actions automatisent la validation et le déploiement contrôlé. »

Ne conserver que les fonctionnalités effectivement mises en œuvre.

## 2. Architecture

```mermaid
flowchart TD
  S["Synthea CSV"] --> P["Python — producteur / rejeu"]
  P --> PS["Pub/Sub — topic événements + subscription"]
  PS --> D["Dataflow / Apache Beam"]
  D --> V["Validation / normalisation"]
  V --> E["BigQuery — événements valides"]
  V --> Q["BigQuery ou Pub/Sub — quarantaine"]
  E --> M["BigQuery — événements dédupliqués"]
  V --> K["Beam — déduplication métier bornée"]
  K --> W["Beam — fenêtrage et agrégation"]
  W --> A["BigQuery — agrégats temporels"]
  M --> R["Requêtes / Dataform facultatif"]
  A --> R
  Q --> X["Inspection, correction puis rejeu contrôlé"]
  X -.-> PS
  G["GitHub Actions / Terraform"] -.-> PS
  G -.-> D
  L["Cloud Monitoring / Logging"] -.-> D
  L -.-> PS
```

Prévoir une politique de sortie pour les erreurs d'écriture BigQuery, pas uniquement pour les erreurs de validation. L'agrégation Beam doit utiliser des événements dédupliqués en amont : voir section 5.

## 3. Modèle de messages et producteur Python

Commencer avec les rencontres et conditions, puis étendre aux procédures et traitements. Les champs cliniques viennent exclusivement des fichiers sources. L'enveloppe technique est créée par le simulateur.

| Champ proposé | Rôle |
|---|---|
| event_id | Identifiant stable de l'événement logique, identique lors d'un retry |
| event_type | Type de ressource |
| schema_version | Version du contrat JSON |
| source_record_id | Identifiant source s'il existe, sinon clé documentée |
| patient_id | Identifiant synthétique si présent |
| clinical_event_time | Date clinique d'origine, si disponible |
| event_time | Horodatage simulé utilisé par Beam |
| published_at | Heure réelle de publication |
| replay_id | Identifiant de la campagne de rejeu |
| payload | Champs issus de la ressource source |
| source_batch_id | Référence vers le lot ou instantané batch |

- [ ] Générer event_id à partir d'une clé source vérifiée (ou d'une référence de ligne stable d'un instantané), avec espace de noms par ressource ; ne pas utiliser l'heure d'envoi comme clé.
- [ ] Versionner le schéma JSON et limiter les évolutions incompatibles.
- [ ] Paramétrer le débit, le nombre de messages, la vitesse temporelle, la graine des scénarios et les taux de doublons/erreurs.
- [ ] Conserver le registre des publications confirmées par Pub/Sub ; gérer les échecs et retries sans changer event_id.
- [ ] Injecter volontairement des cas invalides et des événements tardifs, séparément des événements de référence.
- [ ] Pour le rejeu, convertir les dates historiques en une chronologie simulée proche de l'heure courante ; conserver les dates originales et documenter l'accélération. Éviter qu'un jeu entier historique soit considéré tardif dès sa publication.

## 4. Temps événementiel, fenêtres, watermarks et triggers

| Notion | Mise en pratique |
|---|---|
| Event time | Horodatage simulé de l'événement |
| Processing time | Heure à laquelle il est effectivement traité |
| Fenêtre fixe | Compter les événements par type et par fenêtre d'une minute (exemple) |
| Watermark | Estimation de progression du temps événementiel gérée par le runner |
| Trigger | Émission initiale, puis corrections éventuelles des résultats tardifs |
| Allowed lateness | Tolérance proposée de deux minutes pour le scénario de test |

- [ ] Définir les timestamps Beam à partir de event_time via un mécanisme compatible avec la source Pub/Sub choisie.
- [ ] Tester des événements reçus en ordre, hors ordre, dans la tolérance de retard, puis au-delà.
- [ ] Produire des résultats fenêtrés avec window_start, window_end, event_type, replay_id et informations de pane selon stratégie.
- [ ] Choisir le mode d'accumulation : si panes cumulatives, conserver la dernière version logique par fenêtre ; si panes non cumulatives, dédupliquer les panes avant somme. Ne pas additionner naïvement des résultats cumulatifs.
- [ ] Documenter la politique concernant les événements au-delà du retard autorisé. Ils peuvent rester dans la table événementielle, mais ne pas contribuer à certains agrégats Beam ; réconcilier ensuite les agrégats à partir des événements stockés.
- [ ] Jouer un scénario déterministe avec Beam TestStream afin de faire avancer timestamps, watermark et temps de traitement et vérifier les résultats attendus.

Ne pas simuler un watermark en comparant simplement l'heure locale au timestamp ; le comportement dépend du runner et de la configuration.

## 5. Déduplication, garanties de livraison et stockage

- Pub/Sub peut redélivrer des messages. Les doublons applicatifs republiés peuvent également recevoir des identifiants Pub/Sub différents.
- Choisir et documenter le mode de traitement Dataflow (exactly-once pour le scénario d'agrégation de référence) et le mode d'écriture BigQuery (Storage Write API avec comportement approprié et support vérifié pour la version Beam retenue).
- Même avec ces mécanismes, la déduplication métier nécessite un event_id stable et une stratégie explicite. Pour le MVP, configurer la déduplication par attribut event_id dans la source lorsque compatible, dans sa fenêtre de garantie, puis produire une vue canonique BigQuery dédupliquée pour les doublons séparés dans le temps.
- Pour démontrer des agrégats streaming fiables sur une fenêtre donnée, dédupliquer **avant** l'agrégation (attribut source et, si nécessaire, état par clé avec durée de rétention bornée). Tester le dépassement de cette durée ; documenter les limites et réconcilier avec la vue canonique.
- Séparer l'identité de l'événement de l'identité de campagne : pour mesurer indépendamment plusieurs rejeux, utiliser des tables isolées ou la clé (replay_id, event_id). Un retry au sein de la même campagne conserve les deux identifiants.
- Ne pas promettre exactement une écriture pour toutes les situations, notamment lors de republications et effets externes.

Tables proposées :

| Table | Grain |
|---|---|
| synthea_stream.events_received | Événement valide reçu/écrit, doublons possibles selon configuration |
| synthea_stream.events_canonical | Vue ou table dédupliquée par replay_id et event_id |
| synthea_stream.window_metrics | Fenêtre, type, campagne et version du résultat |
| synthea_stream.rejects | Erreur enregistrée et référence du message |
| synthea_stream_audit.replay_runs | Campagne de rejeu et mesures |

Partitionnement selon event_time ou date de réception selon l'usage, clustering par type ou event_id si pertinent ; protéger les datasets de test et production contre tout mélange accidentel.

## 6. Erreurs, quarantaine et reprise

Distinguer :
- message invalide : format JSON, version ou champs obligatoires → sortie Beam dédiée, raison de rejet et référence source ;
- erreur d'écriture BigQuery : sortie d'erreurs du connecteur lorsqu'elle est disponible, retries contrôlés et quarantaine ;
- panne transitoire : reprise selon le mécanisme de la source/runner, alerte en cas de persistance ;
- dead-letter topic Pub/Sub : mécanisme de livraison de la subscription, distinct des rejets métiers Beam.

Prévoir des messages de quarantaine avec original ou pointeur, code d'erreur, date, replay_id, event_id si disponible, nombre de tentatives. Interdire les boucles automatiques de rejeu ; corriger le problème puis republier de manière contrôlée avec les mêmes identifiants quand il s'agit du même événement.

Tester arrêt/reprise et interruption du producteur ; documenter rétention des messages et stratégie de rattrapage. Pour terminer une démonstration, arrêter le producteur, laisser traiter le backlog et arrêter correctement le job Dataflow selon le comportement souhaité (drain ou cancel après évaluation).

## 7. Scénarios de test et critères de réussite

| Scénario | Preuve attendue |
|---|---|
| Messages valides | Les événements attendus apparaissent dans la vue canonique |
| JSON incorrect / champ manquant | Rejet avec motif identifiable |
| Retry du producteur | Même event_id ; pas de double compte logique |
| Doublon éloigné dans le temps | Limite de déduplication streaming documentée ; réconciliation canonique |
| Événements tardifs | Agrégats corrigés ou exclus conformément à la politique |
| Panne / redémarrage | Reprise testée, anomalies détectées et documentées |
| Erreur BigQuery | Signalement et traitement séparé des rejets |
| Rejeu corrigé | Reprise sélective, pas de boucle infinie |
| Réconciliation batch/streaming | Même historique synthétique et règles métier : écarts identifiés, expliqués et corrigés |

- [ ] Tester localement les transforms Beam avec DirectRunner et TestStream.
- [ ] Créer une campagne GCP courte à débit faible, puis augmenter selon budget.
- [ ] Comparer publications confirmées, identifiants valides distincts, rejets, doublons et backlog restant. Les retries ne sont pas de nouveaux événements métier ; éviter les égalités naïves entre compteurs de tentatives.
- [ ] Après épuisement du backlog, expliquer les différences éventuelles entre données reçues, tables canoniques et agrégats temporels.

## 8. Observabilité et mesure des performances

- Cloud Monitoring : backlog Pub/Sub, âge des messages non acquittés, débit, watermark/data freshness, erreurs et ressources workers Dataflow.
- Cloud Logging : logs structurés, replay_id et codes d'erreur ; pas de payload complet dans les journaux courants.
- Métriques Beam : éléments valides, erreurs de parse, violations de schéma, agrégats.
- Mesurer plusieurs débits de rejeu (exemple de paliers à choisir selon budget), taux de succès, débit effectivement traité et latences p50/p95/p99 si l'échantillon est suffisant.
- Définir précisément les temps utilisés : published_at → processed_at pour une latence de traitement ; mesurer séparément l'arrivée observable dans BigQuery si possible. La date clinique d'origine n'est pas utilisée pour la latence du pipeline.
- Documenter taille des messages, nombre de workers, durée de test, coût et configuration du mode de streaming.
- Mettre des alertes simples sur les échecs, la croissance du backlog et les rejets ; définir les seuils après le premier benchmark. Aucun SLA de production n'est revendiqué.

## 9. Structure du dépôt

```text
02-synthea-gcp-streaming-pipeline/
├── README.md
├── .gitignore
├── .env.example
├── requirements.txt
├── generator/replay_synthea.py
├── schemas/event_v1.json
├── dataflow/
│   ├── pipeline/{main,validation,deduplication,windowing,sinks}.py
│   ├── tests/
│   └── template/                 # Flex Template en extension
├── sql/{canonical_events,reconciliation}.sql
├── dataform/                     # extension facultative
├── terraform/
├── .github/workflows/{ci.yml,cd-dev.yml}
├── tests/{fixtures,integration}/
└── docs/{architecture,message_schema,replay_and_limitations,runbook,benchmark}.md
```

## 10. Livrables portfolio

- [ ] Producteur de rejeu reproductible avec contrat JSON versionné.
- [ ] Topic, subscription, pipeline Dataflow fonctionnel et résultats BigQuery.
- [ ] Tests unitaires et temporels déterministes ; tests de reprise et déduplication.
- [ ] Sorties de quarantaine et procédure de correction/rejeu.
- [ ] Tableau de suivi des métriques et résultats réels de benchmark.
- [ ] Réconciliation des événements et agrégats ; comparaison avec batch.
- [ ] Terraform et CI/CD ; documentation des coûts, limites et nettoyage.
- [ ] Captures du job, requêtes BigQuery et exemple de démonstration sans secrets.

---

# SOCLE COMMUN — INFRASTRUCTURE, CI/CD, SÉCURITÉ ET COÛTS

À mettre en place progressivement dans chaque dépôt ; réutiliser les principes appris sur OpenDAMIR, sans importer inutilement Kestra ou dbt dans les projets natifs GCP.

## 1. Infrastructure as Code

Terraform : versions du provider, variables, outputs, backend distant GCS initialisé séparément et protégé, environnement de développement. Activer les API nécessaires et provisionner les ressources adaptées :

- Batch : buckets/objets, datasets BigQuery, comptes de service, IAM, Dataform et Composer selon la configuration validée.
- Streaming : topics, subscriptions, rétention, datasets et tables, compte de service worker, buckets de staging ; Artifact Registry uniquement si images/Flex Templates utilisés.
- Les jobs batch et streaming sont exécutés ou lancés par l'orchestrateur ou une procédure de déploiement : ne pas confondre ressources durables et jobs temporaires.
- Dev et démonstration isolés : noms, comptes de service, datasets et états Terraform distincts. Un projet GCP séparé est préférable si le budget et la configuration le permettent. Pas d'obligation de créer un environnement Prod permanent pour un portfolio.

## 2. GitHub Actions

| Workflow | Batch | Streaming |
|---|---|---|
| CI pull request | pytest, Spark local, import DAG, compilation Dataform, terraform fmt/validate | pytest, DirectRunner, TestStream, contrat JSON, terraform fmt/validate |
| CD Dev après validation | Plan/apply Terraform contrôlé, publication artefacts Spark et DAG, configuration/version Dataform, smoke test | Plan/apply contrôlé, publication artefact Beam, lancement d'un petit test Dataflow autorisé |
| Démonstration sur demande | DAG sur un lot identifié | Job avec débit et durée bornés, puis arrêt |
| Promotion facultative | Même version testée avec plan et environnement distincts | Même artefact testé, mise à jour ou remplacement contrôlé du job |

Verrouiller les versions de Python, PySpark, Beam, Dataform, providers et actions GitHub ; versionner les artefacts par SHA Git. Documenter les incompatibilités éventuelles avec les runtimes cloud choisis. Les PR non approuvées ne doivent obtenir aucun accès cloud. Ne pas lancer un traitement volumineux ou un job streaming permanent à chaque push.

Pour rollback : revenir à la dernière version validée du code et des artefacts ; les données et modifications d'infrastructure exigent une procédure spécifique de restauration et ne sont pas automatiquement annulées.

## 3. Sécurité

- Workload Identity Federation pour GitHub Actions, identifiants temporaires, aucune clé JSON permanente dans Git.
- Comptes de service séparés pour orchestration, Spark, Dataform, producteur, Dataflow worker et CI/CD selon les rôles nécessaires ; appliquer le principe du moindre privilège.
- Restriction des autorisations au dépôt et environnements de confiance, protéger états/plans Terraform et journaux.
- Secret Manager uniquement si des secrets réels sont nécessaires ; documenter les variables sans valeurs sensibles dans .env.example.
- Utiliser des données synthétiques exclusivement ; ne jamais mélanger ces projets publics avec les données ou identifiants du SNDS manipulés professionnellement.
- Vérifier les régions compatibles entre services et datasets, accès réseau, quotas et droits avant chaque déploiement.

## 4. Maîtrise des coûts

- Définir un budget et des alertes de facturation avant les premiers tests ; une alerte ne constitue pas un plafond automatique.
- Composer implique un environnement managé dont certains coûts peuvent persister entre les DAG : le créer pour les sessions de pratique et le supprimer après sauvegarde des artefacts si nécessaire.
- Limiter les tailles initiales des jobs Dataproc, nombre de workers et durée des jobs Dataflow ; arrêter les producteurs et jobs après chaque séance.
- Utiliser les estimations de requêtes BigQuery, limites d'octets analysés lorsqu'applicables, partitions et expiration des tables temporaires.
- Définir des règles de cycle de vie GCS adaptées aux données de test ; conserver les sources nécessaires à la reproductibilité.
- Vérifier les coûts réels après les essais ; détruire uniquement les ressources éphémères prévues en conservant le backend Terraform, les données et les preuves nécessaires.
- Effectuer la majeure partie des tests en local ; démarrer les services managés seulement pour les tests d'intégration et démonstrations.

Aucun coût précis ni volume maximal n'est fixé avant choix des régions, runtimes et configurations.

## 5. Documentation officielle à consulter pendant l'apprentissage

- [Composer et Dataproc Serverless](https://docs.cloud.google.com/composer/docs/composer-3/run-dataproc-workloads)
- [Dataform — créer des tables et incrémental](https://docs.cloud.google.com/dataform/docs/create-tables)
- [Dataform — assertions](https://docs.cloud.google.com/dataform/docs/test-data)
- [Dataflow — lecture depuis Pub/Sub et déduplication](https://docs.cloud.google.com/dataflow/docs/concepts/streaming-with-cloud-pubsub)
- [Dataflow — modes de streaming](https://docs.cloud.google.com/dataflow/docs/guides/streaming-modes)
- [Dataflow — écriture dans BigQuery](https://docs.cloud.google.com/dataflow/docs/guides/write-to-bigquery)
- [Apache Beam — guide de programmation, fenêtres et triggers](https://beam.apache.org/documentation/programming-guide/)

Vérifier les versions des SDK et le support des fonctionnalités lors de la réalisation des projets, qui n'interviendra pas nécessairement immédiatement.

---

# MES RECOMMANDATIONS FINALES

## 1. Priorités pédagogiques : ne pas chercher à tout réaliser d'un coup

| Niveau | Batch | Streaming |
|---|---|---|
| Indispensable (MVP) | Composer, Dataproc, GCS Parquet, BigQuery, Dataform, contrôles et test de rejeu | Producteur, Pub/Sub, Beam/Dataflow, BigQuery, validation, rejets et identifiants stables |
| Professionnalisation | Incrémental, backfill, manifestes, assertions, benchmarks, Terraform, CI/CD | Fenêtres, watermark, retards, déduplication, reprise, métriques, Terraform, CI/CD |
| Facultatif après validation | Looker Studio et extension des ressources | Flex Template, Dataform complémentaire et tableau de bord |

Terminer d'abord le batch, puis passer à la seconde partie de Google Skills Boost et au streaming. Le perfectionnement ne doit pas retarder indéfiniment la suite du programme.

## 2. Faire de Synthea Batch un projet GCP natif, pas une copie d'OpenDAMIR

OpenDAMIR démontre l'industrialisation d'un historique réel agrégé avec Kestra et dbt Fusion. Synthea Batch démontre surtout l'orchestration Airflow managée, Dataform et la modélisation de données synthétiques relationnelles. Ne pas remplacer ces outils par les technologies déjà utilisées dans OpenDAMIR. Justifier Spark à partir du volume mesuré tout en expliquant son intérêt pédagogique.

## 3. Relier intelligemment les deux projets Synthea

Utiliser si possible le même instantané de données, les mêmes identifiants et des règles métier communes. Comparer les événements canoniques issus du streaming avec les résultats batch sur le même périmètre, en distinguant dates cliniques et dates de rejeu. Ce test de réconciliation renforce considérablement le portfolio : il montre que les architectures produisent des données cohérentes, pas seulement que les services GCP communiquent.

## 4. Prioriser qualité et compréhension plutôt que multiplication des outils

Ne pas ajouter Kafka, Kubernetes, Flink, Kestra, dbt ou Bruin à ces deux projets sans nécessité démontrée. Terraform et GitHub Actions sont proposés comme prolongement logique des compétences travaillées sur OpenDAMIR, mais ne doivent pas empêcher la réalisation du MVP. Dataform dans le streaming et les tableaux de bord restent facultatifs.

## 5. Préparer les preuves pour les entretiens

Pour chaque projet, être capable d'expliquer :
- pourquoi cette architecture plutôt qu'une solution plus simple ;
- comment sont traités erreurs, doublons, retards et reprises ;
- comment sont vérifiées les données ;
- combien coûte et combien de temps prend un traitement mesuré ;
- comment déployer, tester et arrêter les ressources ;
- quelles sont les limites du jeu synthétique.

Mon conseil : commencer les candidatures dès que le projet OpenDAMIR est fonctionnel et explicable. Ajouter ensuite Synthea Batch et Streaming au portfolio au fur et à mesure de leur validation. L'objectif est de valoriser le parcours SNDS existant par des preuves concrètes de Data Engineering GCP.
