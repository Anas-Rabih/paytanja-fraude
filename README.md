# PayTanja : détection de fraude en temps réel

Mini-projet Big Data (Pr. H. Zili). Données entièrement générées.

**État :** étape 3 sur 6 (cluster, générateur, historique Iceberg Bronze, détection). Cassandra et Airflow à venir.

**Référence :** [cahier des charges](docs/cahier-des-charges.md) (exigences, architecture, planning, risques).

## Démarrer

Prérequis : Docker avec Compose v2, Python 3.12, `make`, Java 17 ou 21 (désigné par `JAVA_HOME`). Le premier lancement de Spark télécharge ses connecteurs.

```bash
make up        # Kafka (3 brokers), Cassandra (1 nœud), topics
make amorcer   # 3 jours passés dans Bronze, historique arrêté
make moyenne   # moyenne par carte, de Bronze vers Gold
make historique  # Kafka vers Iceberg Bronze, dans son propre terminal
make detection   # les deux règles vers le topic alertes, dans son propre terminal
make generer   # envoie les paiements, Ctrl+C pour arrêter
make alertes   # affiche 10 alertes
make latence   # p50, p95 et max des alertes sur 5 min de flux
make lire      # dans un autre terminal : affiche 10 messages
make describe  # leaders, répliques, ISR
make verifier  # compare Bronze à Kafka, une fois le topic rattrapé
make test      # tests, sans Docker
make test-reprise  # kill -9 pendant un envoi, avec les conteneurs
make test-reprise-detection  # kill -9 de la détection pendant un envoi
make reset     # efface Kafka, checkpoints et warehouse, après confirmation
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

## Choix de l'étape 2

Versions : PySpark 4.1.4, connecteur Kafka 4.1.4, Iceberg 1.12.0.

| Choix | Raison |
|---|---|
| `MERGE` sur `tx_id` après `dropDuplicates` | Spark rejoue un lot interrompu : le `MERGE` ignore ce qui est déjà écrit. Il ne dédoublonne pas sa propre source, d'où `dropDuplicates` |
| Filtre sur les jours du lot, table partitionnée par `days(ts)` | Le `MERGE` n'ouvre que les fichiers de ces jours |
| Partition, offset et horodatage Kafka dans Bronze | Remonter d'une ligne à son message ; ils sont `NULL` pour l'amorçage |
| Table `transactions_rejets` | Garde et compte les JSON invalides ; décompte exact même après un rejeu |
| Verrou tenu par la JVM | Un seul programme écrit dans Bronze ; libéré même après `kill -9` |
| Identifiant du topic gardé avec le checkpoint | Refuse de reprendre sur un topic recréé, ce qui sauterait des messages sans erreur |
| Amorçage écrit dans Bronze, sans Kafka | Des paiements anciens ne doivent pas déclencher d'alertes |

### Test de reprise (24/12/2026, vrais conteneurs, table amorcée de 450 000 lignes)

`make test-reprise` tue Python et la JVM avec `kill -9` deux fois pendant un envoi : au milieu d'un lot, puis après le commit Iceberg mais avant la validation du checkpoint. Il envoie aussi 20 doublons et 5 JSON invalides.

| Mesure (cumul de deux exécutions) | Kafka | Bronze |
|---|---|---|
| Messages valides | 7 084 | |
| `tx_id` distincts | 7 044 | 7 044 |
| JSON invalides | 10 | 10 |
| `tx_id` manquants / en double | | 0 / 0 |

## Choix de l'étape 3

| Choix | Raison |
|---|---|
| Une requête Spark par règle, un lot par seconde | La règle montant, sans état, n'attend pas la règle rafale |
| `ts` à plus de 1 min dans le futur écartés avant le watermark | Le watermark suit le plus grand `ts` vu : un seul `ts` futur ferait perdre les paiements suivants. Avec 1 min de tolérance et 2 min de délai, il reste toujours au moins 1 min derrière l'heure de réception Kafka ; un test le prouve |
| Rang dans la fenêtre trié par `ts` | Chaque transaction à partir de la 6e est signalée, même si plusieurs arrivent dans le même lot |
| `collect_set` sur (`ts`, `tx_id`) | Compte des transactions distinctes : Kafka peut contenir des doublons |
| Mémoire des alertes déjà envoyées | En mode `update`, une fenêtre ressort à chaque paiement. Mémoire perdue à l'arrêt : un renvoi est alors possible, éliminé par le `MERGE` sur (`tx_id`, `regle`) |
| Moyenne en cache, numéro de snapshot Iceberg vérifié chaque minute | Rechargée seulement si la table a changé, sans relancer la détection |
| Moyenne calculée sans les montants > 10 fois la médiane | L'amorçage contient des fraudes sans alerte ; la médiane y est peu sensible |
| Schéma de lecture limité à 4 champs | `fraude_injectee` n'est jamais lu ; un test le prouve |

Score : `1 - seuil / (2 x valeur)`, soit 0,5 au seuil, puis vers 1. La valeur est le montant, ou le rang dans la rafale.

### Latence (heure Kafka de l'alerte moins `ts` du paiement)

Mesure `make latence` du 24/12/2026 ([capture](docs/captures/14-latence.png)) : 5 min de flux à environ 20 paiements par seconde, avec l'historique en marche sur la même machine. Les paiements d'un rattrapage sont exclus.

| Règle | Alertes | p50 | p95 | max |
|---|---|---|---|---|
| montant | 15 | 1,42 s | 1,77 s | 1,77 s |
| rafale | 37 | 1,20 s | 1,71 s | 1,79 s |
| toutes | 52 | 1,23 s | **1,71 s** | 1,79 s |

Objectif p95 < 5 s atteint. Avec 52 alertes, le p95 repose sur les 3 plus lentes : c'est un ordre de grandeur. L'heure Kafka est celle de l'envoi par la détection, avant l'accusé de réception des répliques.

### Arrêt brutal de la détection

`make test-reprise-detection` tue Python et la JVM deux fois pendant un envoi, puis recalcule les alertes attendues en Python, sans Spark. Dernier résultat (24/12/2026) : 90 alertes attendues (29 montant, 61 rafale), 90 reçues, 0 manquante, 0 en trop, 3 renvois après relance ([capture](docs/captures/13-reprise-detection.png)).

## Limites connues

- Un paiement dont le `ts` a plus de 1 min d'avance sur l'heure Kafka est ignoré par la détection, mais gardé dans Bronze. L'horloge de l'émetteur doit donc être à peu près juste.
- Une rafale étalée sur 50 à 60 s peut échapper aux fenêtres, qui avancent par pas de 10 s.
- Une carte absente de Gold n'a pas de moyenne, donc pas d'alerte montant.
- Lors d'un rattrapage de plus de 200 000 messages, les partitions peuvent avancer inégalement et des paiements arriver après le watermark.
- `make test-reprise-detection` ajoute environ 10 % de fraudes au topic courant : faire `make reset` avant de mesurer la précision et le rappel.

- Un lot toutes les 30 s crée beaucoup de petits fichiers Iceberg : un compactage sera nécessaire sur la durée.
- Un `kill -9` peut laisser des fichiers orphelins, invisibles des lectures mais présents sur le disque.
- Le filtre par jour suppose qu'un même `tx_id` garde toujours le même `ts`, ce que garantit le générateur.
- `make test-reprise` ajoute ses messages, doublons et JSON invalides compris, au topic courant.
- L'idempotence ne couvre pas une relance du générateur : les nouveaux `tx_id` sont de nouveaux paiements. Un message envoyé deux fois est éliminé par le `MERGE`.
- `make down` efface les données Kafka : faire ensuite `make reset`, sinon l'historique refuse de redémarrer. Pour tester une panne, utiliser `docker stop kafka-3`.

## Usage d'assistants IA

Le cahier des charges et le code des étapes 1 à 3 ont été rédigés avec Claude (Anthropic), à partir du cours. À compléter par le binôme : relecture, tests et modifications.
