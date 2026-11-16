# Dashboard — Détection de fraude bancaire

Interface web (Streamlit) qui visualise le travail du pipeline : transactions, alertes, latence,
modèle Isolation Forest, audit Delta Lake et règles métier. Elle lit **directement les tables
Delta** produites par le streaming, **sans Spark ni Java**, et se met à jour toute seule.

## Intégration (2 minutes)

1. Copier le dossier `dashboard/` **à la racine du projet** (à côté de `scripts/`, `config/`, `models/`).
   Aucun fichier existant n'est modifié.
2. Installer les dépendances (dans le venv du projet) :

   ```powershell
   python -m pip install -r dashboard/requirements.txt
   ```

3. Lancer :

   ```powershell
   python -m streamlit run dashboard/app.py
   ```

   ou double-cliquer `dashboard\run_dashboard.bat` (Windows) / `./dashboard/run_dashboard.sh` (Linux, macOS).
   Le navigateur s'ouvre sur <http://localhost:8501>.

## Utilisation

- **Source des données** (barre latérale) : *Delta Lake* lit vos vraies tables (`delta/`) ; *Démonstration*
  génère des données synthétiques pour présenter l'interface sans pipeline actif. Tant que vous
  n'avez pas choisi vous-même, le dashboard passe tout seul en *Delta Lake* dès que le streaming écrit.
- **Rafraîchissement automatique** (5 s par défaut) : chaque nouveau commit Delta apparaît sans recharger la page.
- **Fenêtre d'analyse** : mesurée à partir de la dernière transaction reçue. **Filtres** : niveau de risque, règle, utilisateur.
- **Fuseau horaire** : Africa/Casablanca par défaut (les horodatages Delta sont en UTC).

| Onglet | Contenu |
|---|---|
| Vue d'ensemble | KPI, transactions dans le temps par niveau de risque, règles déclenchées, alertes par ville, dernières alertes |
| Alertes & latence | latence événement → alerte (min / médiane / P95 / max) face à l'objectif « sous la seconde » du sujet, détail d'une alerte, export CSV |
| Transactions | montant vs risque, vélocité (seuil > 3), canaux POS / WEB / MOBILE, utilisateurs les plus signalés, explorateur |
| Modèle ML | précision / rappel / F1 / AUC, matrice de confusion, règles vs modèle vs règles + modèle, rappel par scénario, distribution des scores |
| Audit & qualité | événements rejetés et motifs (JSON invalide, watermark), Threat Intelligence, flux archivés, inventaire et partitions Delta |
| Pipeline & règles | schéma d'architecture, seuils métier, politique de décision, état des composants |

## Alertes et latence

- **Alertes** : le dashboard affiche *toutes* les alertes réelles. Une transaction décidée `BLOCK_SIMULATION` dans
  `clean_transactions` est une alerte, même si la table `fraud_alerts` ne la contient pas. Dans ce cas elle est
  **reconstituée** (colonne « Mesure ≈ ») et un avertissement indique l'écart avec les numéros de batch de chaque table.
- **Latence d'une alerte** = `alert_timestamp − event_timestamp` (exacte quand l'alerte vient de `fraud_alerts`).
- **Latence de chaque transaction** = heure d'écriture du fichier Delta qui la contient − `event_timestamp`
  (alertée ou non ; légèrement supérieure à l'émission de l'alerte, qui part avant l'écriture Delta).
- Les scénarios `velocity`, `geographic` et `late` du producteur **antidatent** les transactions : leur latence inclut ce
  décalage artificiel. L'option « Ignorer les événements antidatés » les écarte ; `--scenario mixed` mesure la vraie latence.
- Si `fraud_alerts` est incomplète : Delta ignore une écriture dont le numéro de batch est ≤ au dernier enregistré. Cela arrive
  quand `checkpoints/` est supprimé sans `delta/`. Remise à zéro : `Remove-Item -Recurse -Force checkpoints, delta`.

## Configuration

Les chemins et seuils sont lus dans `config/settings.py` du projet. Variables d'environnement facultatives :

| Variable | Rôle |
|---|---|
| `FRAUD_DELTA_DIR` | dossier des tables Delta (défaut : `delta/`) |
| `FRAUD_MODEL_METRICS_PATH` | métriques du modèle (défaut : `models/isolation_forest/model.metrics.json`) |

## Comment ça marche

`fraud_dashboard/delta_reader.py` rejoue le journal `_delta_log/` (commits JSON, checkpoints) pour savoir quels
fichiers Parquet sont actifs, lit uniquement ceux-là avec pyarrow et restitue les colonnes de partition
(`risk_level`, `dt`). La lecture est **incrémentale** : seuls les nouveaux commits et fichiers sont lus.
Il a été validé contre la bibliothèque de référence `deltalake` (ajouts, overwrite, checkpoints).

## À savoir

- Les **métriques du modèle** viennent de `model.metrics.json` : elles portent sur des données **synthétiques**
  (affiché dans l'interface), pas sur une performance réelle.
- La **latence** affichée est celle du pipeline réel (`alert_timestamp − event_timestamp`) ; elle reste de l'ordre
  de quelques secondes et la ligne rouge « < 1 s » rappelle l'objectif du sujet.
- Pour un très gros volume, augmentez l'intervalle de rafraîchissement ou réduisez la fenêtre d'analyse.
- Windows : `tzdata` est installé automatiquement par `requirements.txt` (nécessaire au fuseau Africa/Casablanca).
- Les données de démonstration ne sont jamais mélangées aux vraies tables.

## Dépannage

| Symptôme | Cause / solution |
|---|---|
| « En attente de données » | le streaming n'a encore rien écrit : lancer Kafka, le streaming, puis le producteur (ou choisir *Démonstration*) |
| « Pipeline à l'arrêt » | aucune transaction depuis plus de 2 min : le streaming ou le producteur est arrêté |
| Onglet Modèle : métriques introuvables | `python -m scripts.fraud_ml_pipeline` |
| Port déjà utilisé | `python -m streamlit run dashboard/app.py --server.port 8502` |

## Tests

```powershell
python -m pytest dashboard/tests -q
```

Vérifient le lecteur Delta (contre `deltalake`), les filtres, les indicateurs et l'application en mode headless
(démo, tables Delta réelles, dossier vide). Ignorés si `streamlit` n'est pas installé ; les tests Delta
nécessitent en plus `pip install deltalake`.

## Structure

```
dashboard/
├── app.py                  page principale (barre latérale, rafraîchissement, onglets)
├── requirements.txt
├── run_dashboard.bat / .sh
├── .streamlit/config.toml  thème, pas de télémétrie
├── fraud_dashboard/
│   ├── config.py           chemins, seuils, palette (lit config/settings.py)
│   ├── delta_reader.py     lecteur Delta sans Spark
│   ├── data.py             normalisation, filtres, indicateurs
│   ├── demo.py             données de démonstration
│   ├── charts.py           graphiques Altair
│   ├── views.py            les six onglets
│   ├── theme.py            CSS et cartes KPI
│   └── compat.py           compatibilité entre versions de Streamlit
└── tests/test_dashboard.py
```
