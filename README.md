# Albion Online : pipeline d'ingestion Kafka

Pipeline batch qui récupère les prix du marché d'Albion Online depuis Hugging Face, les transporte avec Kafka, puis les valide et les normalise. Les messages rejetés sont isolés dans une DLQ.

```mermaid
flowchart LR
    HF[(Hugging Face<br/>market_prices.parquet)] -->|sha + HF_TOKEN| CON[Connecteur]
    CON --> PROD[Producer] --> RAW[[albion.market.prices]]
    RAW --> VAL[Validateur] -->|valides| OK[[albion.market.prices.validated]]
    VAL -->|rejetés| DLQ[[albion.market.prices.dlq]]
    RAW -.-> CONS[consumer.py] -.-> OUT[(data/output/)]
    AF{{Airflow · DAG quotidien}} -->|ingest| CON
    AF -->|validate| VAL
```

## Démarrage rapide

```bash
docker compose up -d kafka kafka-ui                 # Kafka :9092, Kafka-UI http://localhost:8081
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
echo "HF_TOKEN=hf_xxx" > .env                       # token Hugging Face (dataset à accès contrôlé)

python kafka/scripts/create_topics.py
python kafka/scripts/producer.py --source connector # ne publie rien si le dataset n'a pas changé
python validation/validator.py                      # brut -> validated / DLQ
python kafka/scripts/check_topics.py                # messages, offsets et lag par partition
```

Sans token, on peut publier le jeu d'exemple : `python kafka/scripts/generate_sample.py`, puis `python kafka/scripts/producer.py --source data/input/sample_market_prices.jsonl`.

**Avec Airflow** (étape 4), les trois commandes du pipeline sont lancées par le DAG :

```bash
docker compose up -d --build                        # Kafka, Kafka-UI et Airflow http://localhost:8080
docker exec airflow cat /opt/airflow/standalone_admin_password.txt   # mot de passe de l'utilisateur admin
docker exec airflow airflow dags unpause albion_market_pipeline      # ou le bouton dans l'interface
```

---

## Étape 1 · Cadrage

**Contexte.** Un projet précédent collecte les prix du marché d'Albion Online (API de l'Albion Online Data Project, puis base SQL, puis export Parquet) et les publie sur Hugging Face. Ce projet en réutilise la sortie comme source.

**Question analytique.** Comparer les prix d'un objet selon la ville, la qualité et le moment, et repérer les écarts entre l'achat et la vente pour trouver des opportunités d'achat-revente.

**Source** : [`Sayli84/albion-online-market-prices`](https://huggingface.co/datasets/Sayli84/albion-online-market-prices)

| | |
|---|---|
| Format | Un fichier Parquet, `data/market_prices.parquet` (431 Ko, 47 926 lignes) |
| Accès | HTTPS via `huggingface_hub`. Dataset *gated* : il faut un token (`HF_TOKEN` dans `.env`, jamais versionné) |
| Fréquence | Snapshot publié ponctuellement (dernière version : 6 novembre 2026), identifié par son `sha` |
| Périmètre | Serveur européen, 8 villes (dont le Black Market), qualités 1 à 5 |
| Colonnes | `item_id`, `city`, `quality`, et 4 prix (`sell`/`buy` × `min`/`max`), chacun avec sa date |

**Limites de la source**
- **Snapshot figé.** Le fichier ne contient pas de temps réel et il est remplacé en entier à chaque version : il n'y a pas d'extraction incrémentale native.
- **Prix souvent absents.** Un prix à `0` avec une date `null` signifie « aucun ordre ». C'est le cas pour 70 % des prix de vente et 84 % des prix d'achat.
- **Observations multiples.** 280 couples objet / ville / qualité apparaissent plusieurs fois, à des heures différentes. Ce sont des observations successives, **pas des doublons**.
- **Données collaboratives.** Les prix sont remontés par les joueurs : certains objets ou villes peuvent manquer.
- **Fichier non versionné.** Le Parquet n'est pas dans le dépôt, pour respecter le contrôle d'accès de Hugging Face.

**3V et choix du pattern**

| | Niveau | Conséquence |
|---|---|---|
| Volume | Faible (environ 48 000 lignes) | Traitement en mémoire, sans moteur distribué |
| Vélocité | Faible (snapshots ponctuels) | **Batch** quotidien. Pas de streaming : la source n'émet aucun flux |
| Variété | Faible (un format, un schéma) | Un seul contrat de données |

Le streaming, le micro-batch et le CDC sont écartés : le fichier change en bloc, et nous n'avons pas accès à la base SQL d'origine. Kafka reste utile pour découpler l'extraction du traitement, pour rejouer les messages et pour isoler les rejets.

## Étape 2 · Connecteur

[`connectors/albion_connector.py`](connectors/albion_connector.py)

- **Extraction incrémentale par `sha`.** Le connecteur lit la version du dataset sur l'API Hugging Face (publique, sans token) et la compare à la dernière version ingérée (`data/state/last_ingested.json`). Si elle n'a pas changé, il n'y a rien à faire.
- **Téléchargement à une version précise** (`revision=sha`), avec le token.
- **Messages structurés.** Chaque ligne devient `{source, dataset_sha, extract_date, data: {...}}`.
- **Sha enregistré en dernier.** Il n'est enregistré qu'une fois **tous** les messages livrés à Kafka. Si la publication échoue, la version sera retentée au prochain lancement.

| Scénario testé | Résultat |
|---|---|
| Première ingestion | 47 926 messages publiés, sha enregistré |
| Relance sans changement | 0 message publié |
| Kafka arrêté pendant la publication | Échec, sha **non** enregistré |
| Relance après le retour de Kafka | 47 926 messages publiés |

## Étape 3 · Kafka

| Topic | Partitions | Rétention | Rôle |
|---|---|---|---|
| `albion.market.prices` | 3 | 7 j | Messages bruts |
| `albion.market.prices.validated` | 3 | 7 j | Messages validés et normalisés (étape 5) |
| `albion.market.prices.dlq` | 1 | 30 j | Messages rejetés et raison du rejet |

- **3 partitions.** Une seule suffirait pour le volume actuel. Trois permettent de lancer 3 consumers en parallèle si le volume augmente. On peut ajouter des partitions plus tard, jamais en retirer.
- **1 partition pour la DLQ.** Les rejets sont rares, et une seule partition garde leur ordre d'arrivée.
- **Facteur de réplication de 1**, car il n'y a qu'un seul broker en local. En production : 3 brokers et `min.insync.replicas=2`.
- **Clé `item_id|city|quality`.** Toutes les observations d'un même objet tombent dans la même partition, donc dans l'ordre. La clé prend des milliers de valeurs, ce qui donne une répartition équilibrée : **33 % / 33 % / 34 %** mesurés.
- **Headers.** Chaque message porte `message_id` (identifiant de corrélation), `run_id`, `produced_at`, `source` et `dataset_sha`.

**Scripts** ([`kafka/scripts/`](kafka/scripts/))

| Script | Rôle |
|---|---|
| `create_topics.py` | Crée les topics. Peut être relancé sans effet |
| `producer.py` | Publie avec `--source connector` ou `--source fichier.jsonl`. `--force` republie même sans changement |
| `consumer.py` | Écrit les messages dans `data/output/`. Le JSON illisible part en DLQ |
| `check_topics.py` | Affiche messages, offset commité et lag par partition |
| `generate_sample.py` | Génère 300 lignes fictives pour tester sans token |

**Reprise et doublons**
- **Producer.** `enable.idempotence` et `acks=all` : les renvois automatiques (10 essais en 2 minutes) ne créent pas de doublon dans Kafka.
- **Consumer, « au moins une fois ».** Il écrit sur disque, puis commite l'offset. Un crash entre les deux provoque une relecture : des doublons possibles, mais jamais de perte.
- **Republication du même fichier.** Elle est évitée par le `sha` (étape 2), et le validateur l'absorbe dans tous les cas grâce au dédoublonnage (étape 5).

## Étape 4 · Airflow

[`airflow/dags/albion_market_pipeline.py`](airflow/dags/albion_market_pipeline.py)

Airflow **orchestre** le pipeline : il planifie, enchaîne, relance et trace. Il ne transporte aucune donnée, c'est le rôle de Kafka.

```
create_topics ──► ingest ──► validate          (@daily)
```

| Tâche | Script lancé | Échoue si… |
|---|---|---|
| `create_topics` | `create_topics.py` | Kafka est injoignable (code 1) |
| `ingest` | `producer.py --source connector --run-id {{ run_id }}` | Hugging Face est injoignable, ou des messages ne sont pas livrés (code 1) |
| `validate` | `validator.py --fail-on-alert` | Kafka est injoignable (code 1), ou plus de 5 % de rejets (code 2) |

**Les scripts restent la seule source de vérité.** Le DAG ne recopie aucune logique : chaque tâche lance un script dans un sous-processus, recopie sa sortie dans les logs Airflow, puis traduit son code de sortie (0 pour un succès, sinon un échec). Les scripts se lancent donc toujours de la même façon, à la main ou depuis Airflow.

**Paramètres du DAG**

| Paramètre | Valeur | Raison |
|---|---|---|
| `schedule` | `@daily` | Batch quotidien (étape 1) |
| `catchup` | `False` | La source est un snapshot, pas un historique : il n'y a rien à rattraper pour les jours passés |
| `max_active_runs` | `1` | Deux exécutions en parallèle se disputeraient l'état (`last_ingested.json`, `validator.sqlite`) |
| `retries` | 3, délai de 2 puis 4 puis 8 min | Couvre les coupures réseau (Hugging Face, Kafka). C'est la relance automatique qui manquait au connecteur |
| `execution_timeout` | 30 min par tâche | Une tâche bloquée est arrêtée, et son script avec |
| `force` (paramètre) | `False` | « Trigger DAG w/ config » avec `{"force": true}` : republie même si le `sha` n'a pas changé |

**Choix de conception**
- **Traçabilité.** Le `run_id` Airflow est transmis au producer. Il se retrouve dans les headers Kafka, puis dans la DLQ et les logs du validateur : on remonte d'un rejet jusqu'à l'exécution Airflow qui l'a produit.
- **`validate` tourne même quand rien n'a été publié.** Si le dataset n'a pas changé, `ingest` publie 0 message. Le validateur tourne quand même : il traite les messages restés en attente dans le topic brut (par exemple après l'échec d'une exécution précédente), et s'arrête au bout de 10 s s'il n'y a rien. Sauter cette tâche laisserait ces messages bloqués jusqu'à la prochaine version du dataset.
- **Une alerte qualité n'est pas relancée.** Le code de sortie 2 lève une `AirflowFailException`, qui fait échouer la tâche définitivement. Une relance ne servirait à rien, et masquerait même l'alerte : les messages rejetés étant déjà traités, la deuxième tentative ne lirait aucun nouveau message et réussirait.
- **Relancer ne crée pas de doublons.** On peut relancer une tâche ou une exécution entière sans risque : le `sha` évite de republier la même version (étape 2), et les empreintes du validateur absorbent le reste (étape 5).
- **Bilans dans XCom.** `ingest` renvoie le bilan du producer (statut, `sha`, messages livrés) et `validate` celui du validateur (taux de validation, principales erreurs). Ils sont visibles dans l'onglet XCom de chaque tâche.

**Conteneur Airflow** ([`docker-compose.yml`](docker-compose.yml), [`airflow/Dockerfile`](airflow/Dockerfile))
- **Projet monté sur `/opt/project`.** Les scripts y trouvent `.env` (`HF_TOKEN`) et `data/state/`, qui est partagé avec la machine hôte : l'état est le même que le pipeline soit lancé à la main ou par Airflow.
- **Image dérivée de `apache/airflow:2.10.5`**, avec `requirements.txt` installé. Airflow est réépinglé pour que pip ne le modifie pas.
- **pyarrow épinglé en 21.0.0.** La version 19 fournie par l'image ne sait pas lire le Parquet de Hugging Face (`Repetition level histogram size mismatch`). Les versions au-delà de 21 exigent NumPy 2, incompatible avec l'image. Le build vérifie les imports pour détecter ce genre de problème tout de suite.
- **`KAFKA_BOOTSTRAP_SERVERS=kafka:29092`**, le listener interne : depuis un conteneur, `localhost` désigne le conteneur lui-même.

| Scénario testé | Résultat |
|---|---|
| Première exécution planifiée, dataset inchangé | 3 tâches en succès. `ingest` : statut `unchanged`, 0 message. `validate` : 0 message à traiter |
| Exécution avec `force` | 47 926 messages livrés. `validate` : 47 926 doublons détectés, 0 nouveau message |
| Mauvaise version de pyarrow dans l'image (panne réelle rencontrée) | `ingest` relancée automatiquement 3 fois. Après correction de l'image, la 4ᵉ tentative réussit et l'exécution se termine |
| Kafka arrêté au lancement | `create_topics` échoue et passe en attente de relance. Kafka redémarré : la 2ᵉ tentative réussit, puis toute l'exécution |
| 3 messages invalides publiés (100 % de rejet) | `validate` échoue au 1ᵉʳ essai, **sans relance** (« Immediate failure »). Le log contient l'ALERTE et un WARNING par rejet, avec son `correlation_id` et sa position dans le topic |

## Étape 5 · Qualité des données

Toute la validation se fait **après Kafka**, dans [`validation/validator.py`](validation/validator.py). Le topic brut garde tout, ce qui permet de rejouer la validation si une règle change, et chaque rejet reste traçable par sa partition et son offset.

```
albion.market.prices ─► désérialiser ─► valider ─► normaliser ─► dédoublonner ─┬─► .validated
                                                                                 └─► .dlq
```

**Contrat** : [`CONTRACT.md`](validation/CONTRACT.md) (sémantique, qualité, fraîcheur, évolution, version 1.0.0), [`market_price.schema.json`](validation/schemas/market_price.schema.json) (JSON Schema 2020-12) et [`rules.py`](validation/rules.py).
- **Schéma** :
  - champs obligatoires, `additionalProperties: false` ;
  - `city` dans une liste fermée (`enum`) ;
  - `quality` de 1 à 5 ;
  - prix entiers ≥ 0 ;
  - dates ISO 8601 ou `null`.
- **Règles métier** :
  - un prix > 0 a une date, et un prix à 0 n'en a pas ;
  - min ≤ max ;
  - la date doit exister ;
  - une observation n'est jamais postérieure à l'extraction.
- Le vrai fichier respecte toutes ces règles à 100 % : un rejet signale une vraie anomalie.

**Normalisation**
- Un prix à `0.0` devient `null`.
- `708.0` devient `708`.
- Les dates sont au format `…Z` (UTC).
- L'enveloppe est mise à plat.

**Dédoublonnage et idempotence**
- **Empreinte.** Un doublon est un message dont le contenu normalisé est identique, d'où une empreinte SHA-256 du contenu. La clé seule ne suffit pas : elle revient à chaque nouvelle observation.
- **Mémoire des messages traités** (`data/state/validator.sqlite`) : les empreintes pour les valides, les positions pour les rejets. Rejouer le topic ne produit aucun doublon.
- **Ordre pour chaque lot** : livrer les sorties, puis mémoriser, puis commiter l'offset.

**DLQ, format du cours.** Le corps du message contient `original_message`, `rejection_reason`, `errors`, `rejection_stage`, `rejection_timestamp`, `source_topic`, `source_partition`, `source_offset`, `validator_version` et `correlation_id`. On applique la quarantaine par défaut, une alerte au-delà de 5 %, et un arrêt immédiat en option (`--fail-on-alert`, code de sortie 2).

**Logs structurés (JSON)**
- Un WARNING par rejet, avec `error`, `field` et `correlation_id`.
- Un bilan INFO en fin d'exécution : `validation_rate`, `top_errors`, `latest_observation` (fraîcheur).
- Un WARNING « ALERTE » si plus de 5 % des messages sont rejetés.

**Tests.** `python validation/test_rules.py` vérifie un message valide et 15 cas invalides.

| Scénario de bout en bout | Résultat |
|---|---|
| Fichier réel et 8 messages invalides | 47 926 validés, 8 en DLQ avec leur WARNING |
| Rejeu complet (`--replay`) | 0 nouveau message, ni dans `validated` ni dans la DLQ |
| Republication du même fichier (`--force`) | 47 926 doublons détectés, 0 nouveau message |
| 3 rejets sur 15 messages (20 %) | ALERTE, et code de sortie 2 |
| Rejet d'un message publié par le producer | Son `correlation_id` et son `run_id` se retrouvent dans le log et dans la DLQ |

## Étapes 6 et 7 · À faire

- **Observabilité** : les logs structurés et le `correlation_id` existent déjà dans le validateur. Il reste à suivre les volumes, les erreurs et la fraîcheur, et à définir les seuils d'alerte de tout le pipeline.
- **Tests et documentation** : exécution de bout en bout avec le vrai token, et scénario d'erreur à préparer pour la soutenance.
- **Erreurs réseau vers Hugging Face** : le connecteur ne réessaie pas lui-même, mais le DAG relance la tâche `ingest` automatiquement (3 essais, étape 4). Seule une exécution manuelle en dehors d'Airflow doit être relancée à la main.

## Configuration

| Variable | Défaut |
|---|---|
| `HF_TOKEN` | — (dans `.env`) |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` (depuis un conteneur : `kafka:29092`) |
| `KAFKA_TOPIC_PRICES` / `KAFKA_TOPIC_VALIDATED` / `KAFKA_TOPIC_DLQ` | `albion.market.prices` / `.validated` / `.dlq` |
| `VALIDATION_ALERT_THRESHOLD` | `0.05` |

Jamais versionnés : `.env`, le Parquet téléchargé, `data/state/` et `data/output/`.
