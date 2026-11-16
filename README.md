# Détection de fraude bancaire en temps réel

Mini-projet pédagogique fondé sur des événements **entièrement synthétiques**. Le rapport (architecture, choix, watermark, mesures, limites) est dans [`docs/RAPPORT.md`](docs/RAPPORT.md). Le pipeline utilise Kafka pour le transport, Spark Structured Streaming pour le traitement, Isolation Forest pour compléter les règles explicites et Delta Lake pour l'audit. Aucun système bancaire réel n'est connecté et aucun compte n'est bloqué.

## Architecture et choix techniques

```mermaid
flowchart LR
  P[Producteur Python] --> K[Kafka KRaft]
  K --> S[Spark Structured Streaming]
  S --> R[Règles + Isolation Forest]
  R --> A[security-alerts]
  R --> D[(Delta Lake)]
  A --> C[Consommateur de démonstration]
```

- Kafka `4.1.0` en KRaft, un broker et une partition par topic pour l'exécution locale.
- Spark `4.0.1`, Delta Lake `4.0.1`, Java 17 et Python 3.11 ou ultérieur. Delta publie une compatibilité de la branche 4.0.x avec Spark 4.0.x ([matrice officielle](https://docs.delta.io/releases/)); Spark documente l'exécution locale avec Java 17+ ([documentation officielle](https://spark.apache.org/docs/4.0.1/)).
- Le streaming lit les quatre topics d'entrée. Les profils (`data/user_profiles/profiles.json`) et les indicateurs de menace initiaux (`data/threat_intel/indicators.json`) sont mis en cache et **rechargés automatiquement quand le fichier change** (croisement dynamique, sans relecture à chaque micro-batch). Les indicateurs reçus par le topic `threat-intel` sont conservés dans Delta et pris en compte dès le batch suivant.
- Le temps événementiel est utilisé pour les fenêtres. La vélocité est évaluée sur une **fenêtre glissante de 5 minutes avancée par pas de 30 secondes**, avec un seuil strictement supérieur à trois transactions. Le watermark opérationnel de deux minutes rejette les événements trop tardifs vers `invalid_events`.
- Le changement de `lieu` pour un même utilisateur en moins de quinze minutes sert d'approximation de l'incohérence géographique (pas de calcul de distance).
- **Isolation Forest** (scikit-learn) : MLlib ne fournit pas d'Isolation Forest natif ; le cadrage (§ 8.2) autorise une bibliothèque Python compatible, sans annoncer d'intégration MLlib native. Pour ce mini-projet local, Spark collecte les caractéristiques de chaque micro-batch sur le driver pour appeler `IsolationForest.decision_function`, puis rattache les scores au DataFrame Spark. Cela évite les workers Python UDF, qui ne sont pas fiables dans l'environnement Windows utilisé. Cette intégration convient aux volumes synthétiques de démonstration ; une exécution distribuée à grande échelle devra remplacer ce scoring local par une inférence vectorisée sur les executors ou un service de scoring.
- **Décision** : le score final est le maximum du score ML et du plancher associé à une règle (seuils centralisés dans `config/settings.py`). Une transaction que le modèle signale seul comme anormale (score supérieur ou égal au seuil appris sur la validation) atteint au moins le niveau `HIGH`, donc un blocage simulé. Les règles explicites restent visibles dans `triggered_rules`.
- **Alertes** : les alertes `HIGH` et `CRITICAL` sont publiées dans `security-alerts` **avant** les écritures d'audit Delta, pour ne pas retarder le blocage simulé. Cet ordre donne une livraison « au moins une fois » : après un plantage entre la publication Kafka et l'écriture Delta, le batch rejoué peut republier une alerte.
- Les transactions valides sont écrites dans `clean_transactions`, les alertes dans `fraud_alerts` ; les deux tables sont partitionnées par `risk_level` et `dt`. Les événements invalides, menaces et flux de contexte ont aussi des tables dédiées. Les checkpoints sont conservés séparément dans `checkpoints/`.

## Prérequis et installation (PowerShell)

Installez Docker Desktop et démarrez son moteur. Installez Python 3.11+ et Java 17, puis depuis la racine du projet :

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose up -d --wait
python -m scripts.kafka_topics --wait-seconds 90
```

`delta-spark` configure Delta Lake ; au démarrage Spark télécharge les connecteurs Delta et Kafka Maven si ceux-ci ne sont pas déjà en cache. Une connexion réseau est donc requise lors du premier démarrage Spark. Le broker écoute sur `localhost:9092`.

## Démarrage de la démonstration

Ouvrez des terminaux séparés dans la racine du projet (venv activé dans chacun).

1. Entraîner et enregistrer Isolation Forest (environ 30 s) :

   ```powershell
   python -m scripts.fraud_ml_pipeline
   ```

   Le modèle, le seuil et toutes les métriques sont écrits dans `models/isolation_forest/` (`model.joblib`, `model.metrics.json`).

2. (Optionnel) Initialiser explicitement les tables Delta :

   ```powershell
   python -m scripts.fraud_storage_schema
   ```

3. Démarrer le traitement streaming (attendre `Streaming démarré`, puis environ 20 s) :

   ```powershell
   python -m scripts.spark_fraud_detection_stream --starting-offsets latest
   ```

   Le journal affiche, par micro-batch, la durée de chaque étape (`étape=...`), de chaque écriture Delta (`écriture_delta table=...`) et la durée totale (`duree=...`).

4. Écouter les alertes :

   ```powershell
   python -m scripts.consume_alerts
   ```

5. Injecter des scénarios (choisir un scénario par commande) :

   ```powershell
   python -m scripts.fraud_event_producer --scenario normal --count 5
   python -m scripts.fraud_event_producer --scenario amount --count 1
   python -m scripts.fraud_event_producer --scenario velocity --count 4
   python -m scripts.fraud_event_producer --scenario geographic --count 2
   python -m scripts.fraud_event_producer --scenario suspicious_ip --count 1
   python -m scripts.fraud_event_producer --scenario invalid --count 2     # T06 : JSON mal formé
   python -m scripts.fraud_event_producer --scenario late --count 1        # T07 : événement de plus de 10 min
   ```

   **Flux continu** (normal + fraudes mélangés, canaux WEB / POS / MOBILE) : `--fraud-ratio` fixe la proportion de scénarios frauduleux, `--seed` rend la séquence reproductible, `--count 0` tourne jusqu'à Ctrl+C.

   ```powershell
   python -m scripts.fraud_event_producer --scenario mixed --count 0 --fraud-ratio 0.1 --interval 1 --seed 42
   ```

6. (Optionnel) Mesurer la latence événement → alerte (médiane, P95) pendant l'injection :

   ```powershell
   python -m scripts.measure_latency --max-messages 20 --output latence.json
   ```

Les alertes `HIGH` et `CRITICAL` sont émises dans `security-alerts`, puis le consommateur affiche `BLOCK_SIMULATION`. Il s'agit uniquement d'un message de démonstration.

Pour repartir de zéro : arrêter Spark (Ctrl+C), puis `Remove-Item -Recurse -Force checkpoints, delta`.

**Linux / macOS (bash)** : mêmes commandes `python -m scripts...` ; seuls l'activation du venv et le nettoyage changent :

```bash
python3 -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements.txt
rm -rf checkpoints delta        # repartir de zéro
```

Pour changer les chemins ou le broker, définissez `KAFKA_BOOTSTRAP_SERVERS`, `FRAUD_DATA_DIR`, `FRAUD_MODEL_PATH`, `FRAUD_DELTA_DIR`, `FRAUD_CHECKPOINT_DIR` ou `FRAUD_WATERMARK_DELAY_SECONDS` avant le lancement.

## Tests et critères d'acceptation

```powershell
python -m pytest -q
```

Les tests automatisés (**27 tests réussis**) couvrent le payload et le générateur (dont le flux continu, la graine, les canaux POS/MOBILE, les scénarios `invalid` et `late`), les règles de montant/vélocité/géographie, le signal Threat Intelligence, la décision d'alerte (dont la politique « anomalie du modèle = `HIGH` »), le schéma réel des alertes et des tables Delta (partitions `risk_level`/`dt`, cinq topics), le calcul de latence et l'entraînement du modèle. Les règles sont testées via `scripts/fraud_rules.py`, qui est le **miroir Python** de la logique Spark (le streaming applique les mêmes règles par expressions de colonnes et partage les seuils de `config/settings.py`) ; le comportement Spark lui-même est vérifié par les contrôles d'intégration ci-dessous. Les contrôles d'intégration T06–T10 se font avec Kafka et Spark démarrés.

| Cas | Résultat attendu | Validé |
|---|---|---|
| T01 — transaction valide de 200 MAD | Acceptée, aucune règle métier | oui |
| T02 — 10 001 MAD | `HIGH_AMOUNT`, alerte prioritaire | oui |
| T03 — 4 transactions / 5 min | `VELOCITY` | oui |
| T04 — deux lieux / moins de 15 min | `GEO_INCONSISTENCY` | oui |
| T05 — IP dans Threat Intelligence | `SUSPICIOUS_IP`, risque au moins `HIGH` | oui |
| T06 — JSON invalide | Enregistré dans `invalid_events` ; le flux continue | oui |
| T07 — événement hors watermark | Rejet documenté dans `invalid_events` | oui |
| T08 — alerte prioritaire | Publiée dans `security-alerts` | oui |
| T09 — écriture Delta | Relisible dans les tables Delta | oui |
| T10 — redémarrage | Reprise depuis le checkpoint existant | oui |

Les cas T01 à T10 ont été exercés manuellement le 13/11/2026 avec la version finale du code. Pour T06 et T07, le contenu de `invalid_events` a été relu : le JSON mal formé porte la raison `missing_required_field_or_invalid_amount_or_timestamp`, l'événement daté de 10 minutes plus tôt porte `event_time_older_than_2_minute_watermark`. Pour T10, après relance sans supprimer `checkpoints`, le premier batch non vide est le numéro suivant le dernier batch déjà traité, et les anciennes transactions ne sont pas retraitées.

Pour rejouer T06 et T07 :

```powershell
python -m scripts.fraud_event_producer --scenario invalid --count 2   # T06 : JSON tronqué (relire invalid_events)
python -m scripts.fraud_event_producer --scenario normal --count 1    # une transaction récente doit d'abord être traitée
python -m scripts.fraud_event_producer --scenario late --count 1      # T07 : daté de 10 min -> rejeté (watermark 2 min)
```

### Résultats mesurés (13/11/2026, Windows, exécution locale)

- Environnement : Python 3.13.3, Java 17.0.20, Spark 4.0.1, Delta Lake 4.0.1, Kafka 4.1.0.

**Isolation Forest** (jeu de test synthétique de 1 320 exemples ; découpage 3 600 normales d'entraînement / 1 320 validation / 1 320 test ; hyperparamètres et seuil choisis sur la validation uniquement) :

| Approche | Précision | Rappel | F1 |
|---|---|---|---|
| Règles seules | 0,753 | 0,917 | 0,827 |
| Modèle seul (seuil 0,674) | 0,741 | 0,908 | 0,816 |
| Règles + modèle | 0,727 | 1,000 | 0,842 |

- Modèle seul : ROC-AUC 0,989, PR-AUC 0,900, matrice de confusion TN 1162 / FP 38 / FN 11 / TP 109, taux de prédictions anormales 0,111. Hyperparamètres retenus : `n_estimators=200`, `max_samples=512`, `max_features=1.0`.
- Stabilité sur 5 graines : F1 moyen 0,83 (écart-type 0,02), ROC-AUC moyen 0,990.
- Rappel par scénario (modèle seul / règles seules / combiné) : montant 1,00 / 0,69 / 1,00 ; vélocité 0,85 / 1,00 / 1,00 ; géographie 0,91 / 1,00 / 1,00 ; IP suspecte 0,78 / 1,00 / 1,00.
- Les règles seules atteignent déjà un F1 proche du modèle, car les fraudes synthétiques sont construites avec les mêmes critères. Le modèle apporte surtout la couverture des montants élevés mais inférieurs au seuil de 10 000 MAD. Ces scores ne décrivent que le générateur synthétique du projet.
- Version précédente du modèle (pour mémoire) : précision 0,495, rappel 0,833, F1 0,621. Le modèle ne détectait quasiment pas les IP suspectes, car cette colonne était constante dans les données d'entraînement.

**Latence événement → alerte** (20 transactions `amount`, délai `alert_timestamp − event_timestamp`) :

| Mesure | Minimum | Médiane | P95 | Maximum |
|---|---|---|---|---|
| Série 1 | 8,3 s | 14,8 s | 21,1 s | 21,1 s |
| Série 2 | 7,1 s | 16,1 s | 31,8 s | 31,8 s |

- **L'objectif sous-seconde n'est pas atteint.** Le cadrage précise que cette valeur doit être mesurée et n'est pas un résultat acquis.
- Un micro-batch de 1 à 9 transactions dure 13 à 24 s en régime établi (démarrage à froid : 22 à 41 s, exclu des mesures). La durée dépend peu du nombre de transactions : plusieurs jobs Spark, la relecture de l'historique Delta et les commits Delta pèsent plus que le calcul. Détail d'un batch établi : environ 1 s de lecture et menaces, 1 à 3 s d'historique Delta, 2 à 5 s de fenêtres et scoring, environ 1 s de publication Kafka, puis 7 à 13 s d'écritures Delta (dont 1 à 2 s d'audit différé).
- L'alerte est publiée dans Kafka environ 5 à 11 s après le début du batch ; les écritures Delta suivent et retardent le batch suivant, ce qui domine la latence mesurée.
- Le débit maximal n'a pas été mesuré ; les essais portaient sur de petits lots (1 à 9 transactions par batch).

## Livrables et limites

- `scripts/fraud_event_producer.py` : génération et publication des événements.
- `scripts/fraud_ml_pipeline.py` : création, évaluation (train / validation / test, comparaison règles / modèle) et sérialisation du modèle.
- `scripts/isolation_forest_spark.py` : calcul du score d'anomalie d'un micro-batch (même formule qu'à l'entraînement).
- `scripts/spark_fraud_detection_stream.py` : ingestion, validation, enrichissement, décision, alertes et stockage.
- `scripts/fraud_rules.py` : spécification exécutable (miroir Python) des règles et de la politique de décision, utilisée par les tests.
- `scripts/measure_latency.py` : latence événement → alerte (médiane, P95) lue dans `security-alerts`.
- `notebooks/exploratory_data_analysis.ipynb` : analyse exploratoire du jeu d'entraînement et des scores.
- `data/sample_transactions/` : transactions d'exemple (dont l'exemple du sujet) avec les règles attendues.
- `docs/RAPPORT.md` : rapport (architecture, choix techniques, scénarios, mesures, limites).
- `scripts/fraud_storage_schema.py` : schémas Delta explicites et initialisation.
- `scripts/kafka_topics.py`, `scripts/consume_alerts.py`, `scripts/spark_runtime.py` : infrastructure de démonstration.

Limites connues :

- Latence de l'ordre de la dizaine de secondes (voir ci-dessus), non sous-seconde.
- Isolation Forest est exécuté sur le driver (scikit-learn), pas dans MLlib ni sur les executors.
- L'incohérence géographique est approchée par un simple changement de lieu en moins de 15 minutes.
- Livraison des alertes « au moins une fois ».
- Le blocage est toujours une simulation.

Les métriques ML concernent les données synthétiques générées par ce dépôt, pas des transactions réelles. Le calcul de risque, la politique « anomalie du modèle = `HIGH` » et le changement de lieu sont des choix pédagogiques.