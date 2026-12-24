# PayTanja : détection de fraude en temps réel

Mini-projet Big Data (Pr. H. Zili). Données entièrement générées.

**État :** étape 1 sur 6 (cluster, topics, générateur). Détection, Cassandra, Iceberg et Airflow à venir.

**Référence :** [cahier des charges](docs/cahier-des-charges.md) (exigences, architecture, planning, risques).

## Démarrer

Prérequis : Docker avec Compose v2, Python 3.12, `make`.

```bash
make up        # Kafka (3 brokers), Cassandra (1 nœud), topics
make generer   # envoie les paiements, Ctrl+C pour arrêter
make lire      # dans un autre terminal : affiche 10 messages
make describe  # leaders, répliques, ISR
make test      # tests, sans Docker
make down      # arrête tout et efface les données des conteneurs
```

## Choix de l'étape 1

| Choix | Raison |
|---|---|
| Clé `carte_id` | Les paiements d'une carte restent dans l'ordre, dans une même partition |
| 6 partitions, réplication 3, `min.insync.replicas=2` | Jusqu'à 6 lecteurs en parallèle ; écriture possible avec un broker en panne |
| `acks=all` et idempotence | Un message confirmé est répliqué ; pas de doublon dû aux réessais internes |
| Paiements normaux espacés de 14 à 34 s par carte | Avec le tirage uniforme de `producteur.py`, notre simulation donne environ 10 % de paiements normaux signalés par la règle « rafale » |
| Quelques gros achats et rafales légitimes | Sans cas ambigus, la précision serait artificiellement parfaite |

`fraude_injectee` vaut `null`, `montant` ou `rafale`. Il sert à l'évaluation, jamais aux règles.

## Limites connues

- L'idempotence ne couvre pas une relance du générateur : c'est le `MERGE` sur `tx_id` qui protégera l'historique.
- `make down` efface les données Kafka. Pour tester une panne, utiliser `docker stop kafka-3`.

## Usage d'assistants IA

Le cahier des charges et le code de l'étape 1 ont été rédigés avec Claude (Anthropic), à partir du cours. À compléter par le binôme : relecture, tests et modifications.
