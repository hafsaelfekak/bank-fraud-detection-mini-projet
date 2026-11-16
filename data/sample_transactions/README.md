# Exemples de transactions

`sample_transactions.json` contient des transactions synthétiques (jamais de données réelles) :
l'exemple exact du sujet (`TXN-2026-9901`, 12 500 MAD) puis un échantillon par scénario du producteur,
avec les règles attendues (`expected_rules`). Elles servent de référence pour la démonstration et
la relecture des tests T01 à T07. Les horodatages sont fixés au 2026-10-06T09:30:00Z ; pour les
rejouer en direct dans Kafka, utiliser `python -m scripts.fraud_event_producer` (horodatages = maintenant).
