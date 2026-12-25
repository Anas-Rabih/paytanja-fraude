# PayTanja : détection de fraude en temps réel

Mini-projet Big Data (Pr. H. Zili). Données entièrement générées.

**État :** socle complet, précision et rappel mesurés (cluster, générateur, historique Iceberg Bronze, détection, Cassandra, traitement quotidien Airflow). Restent le rapport et les bonus.

**Référence :** [cahier des charges](docs/cahier-des-charges.md) (exigences, architecture, planning, risques).

## Démarrer

Prérequis : Docker avec Compose v2, Python 3.12, `make`, Java 17 ou 21 (désigné par `JAVA_HOME`). Le premier lancement de Spark télécharge ses connecteurs.

```bash
make up        # Kafka (3 brokers), Cassandra (1 nœud), topics, table ; relançable
make amorcer   # 3 jours passés dans Bronze, historique arrêté
make moyenne   # traite les jours passés pas encore traités, jusqu'à la moyenne par carte
make historique  # Kafka vers Iceberg Bronze, dans son propre terminal
make detection   # les deux règles vers le topic alertes, et Cassandra, dans son propre terminal
make generer   # envoie les paiements, Ctrl+C pour arrêter
make alertes   # affiche 10 alertes
make carte CARTE=C0042  # ses 20 dernières transactions et le temps de réponse
make latence   # p50, p95 et max des alertes sur 5 min de flux
make batch DATE=2026-12-24  # un jour : Silver, contrôle qualité, Gold
make kpi DATE=2026-12-24    # indicateurs par ville
make evaluation DATE=2026-12-24  # précision et rappel de chaque règle
make demo-qualite  # une donnée invalide bloque Gold, dans un warehouse temporaire
make airflow   # Airflow sur http://127.0.0.1:8080, Ctrl+C pour arrêter
make lire      # dans un autre terminal : affiche 10 messages
make describe  # leaders, répliques, ISR
make verifier  # compare Bronze à Kafka, une fois le topic rattrapé
make test      # tests, sans Docker
make test-airflow  # tests du DAG, avec le Python d'Airflow
make test-reprise  # kill -9 pendant un envoi, avec les conteneurs
make test-reprise-detection  # kill -9 de la détection pendant un envoi
make test-reprise-cassandra  # kill -9 pendant l'écriture vers Cassandra
make reset     # efface Kafka, checkpoints, warehouse et table Cassandra, après confirmation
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

## Choix de l'étape 4

| Choix | Raison |
|---|---|
| `PRIMARY KEY ((carte_id), ts, tx_id)`, `ts DESC` | Une partition par carte, déjà triée : `LIMIT 20` lit le début d'une seule partition, sans `ALLOW FILTERING`. `tx_id` distingue deux paiements de même `ts` |
| TTL de 7 jours | Environ 25 000 lignes par carte au plus : partition bornée. Kafka garde aussi 7 jours par défaut |
| Requête Spark séparée, au plus 2 tâches sur 8 | Même pendant un rattrapage, 6 tâches restent libres pour les règles |
| Requête préparée, 64 envois en vol par tâche | Analysée une seule fois par Cassandra ; on n'attend pas chaque réponse avant l'envoi suivant |
| Pas de `BATCH` | Il mélangerait des cartes, donc des partitions : un seul nœud devrait tout coordonner |
| Première erreur levée | Le lot n'est pas validé, il est rejoué. Un `INSERT` de même clé réécrit la même ligne : pas de doublon |
| Seule la requête Cassandra est relancée, toutes les 5 s | Une panne de Cassandra n'arrête pas les alertes |
| UUID de la table gardé avec le checkpoint | Il change si la table est recréée : la détection refuse alors de démarrer, au lieu de laisser un trou |
| `ts` envoyé en millisecondes | Spark donne à Python une date locale sans fuseau, que le pilote prendrait pour de l'UTC |

Pilote : `cassandra-driver` 3.30.1. Python 3.12 a supprimé `asyncore`, l'ancienne boucle réseau du pilote ; la version installée utilise `libev`, vérifié ici avec Python 3.12.

### Cohérence

`CASSANDRA_COHERENCE` règle le niveau des lectures et des écritures, `ONE` par défaut. Exemple : `CASSANDRA_COHERENCE=LOCAL_QUORUM make detection`.

Une lecture voit la dernière écriture confirmée si les répliques lues et écrites se recoupent : **R + W > RF**.

| | RF | Écriture W | Lecture R | R + W > RF | Nœuds en panne tolérés |
|---|---|---|---|---|---|
| TP | 1 | `ONE` = 1 | `ONE` = 1 | 2 > 1, oui | 0 |
| Production | 3 | `LOCAL_QUORUM` = 2 | `LOCAL_QUORUM` = 2 | 4 > 3, oui | 1 par centre |
| À éviter | 3 | `ONE` = 1 | `ONE` = 1 | 2 > 3, non | 2, mais lecture parfois périmée |

`LOCAL_QUORUM` plutôt que `QUORUM` : la majorité est prise dans le centre local, sans attendre un centre distant. La garantie vaut donc à l'intérieur d'un centre. En production, il faut au moins 3 nœuds et `{'dc_tanger': 3}` dans `cassandra/schema.cql`.

### Résultats (24/12/2026, vrais conteneurs)

`make test-reprise-cassandra` tue Python et la JVM deux fois pendant un envoi, puis compare les 20 dernières transactions de chaque carte avec Kafka, relu sans Spark.

| Mesure | Résultat |
|---|---|
| Premier `kill -9` | lot non validé, 0 ligne écrite sur 239 |
| Second `kill -9` | lot non validé, 329 lignes écrites sur 624 |
| Cartes comparées / lignes lues | 500 / 10 000 |
| Cartes différentes de Kafka | **0** |

Contrôle : une ligne supprimée à la main est bien signalée par la comparaison.

Lecture `make carte` : 0,9 à 3,2 ms sur 4 lectures, sans compter la connexion ni la préparation de la requête.

Latence des alertes avec Cassandra et l'historique actifs, `make latence` sur 5 min :

| Règle | Alertes | p50 | p95 | max |
|---|---|---|---|---|
| montant | 7 | 1,26 s | 1,70 s | 1,70 s |
| rafale | 11 | 0,98 s | 1,78 s | 1,78 s |
| toutes | 18 | 1,23 s | **1,78 s** | 1,78 s |

Objectif p95 < 5 s atteint. Avec 18 alertes seulement, le p95 est égal au maximum : l'écart avec les 1,71 s de l'étape 3 n'est pas significatif.

## Choix de l'étape 5

DAG `pipeline_paytanja`, chaque nuit à 00:30 UTC pour la veille : `silver` → `controle_qualite` → `gold_kpi` → `gold_moyenne_carte`.

| Choix | Raison |
|---|---|
| Airflow 3.3.2 dans `.venv-airflow`, avec ses contraintes officielles | Ses dépendances ne se mélangent pas à celles de Spark |
| Chaque tâche lance `.venv/bin/python -m jobs.… {{ ds }}` | Airflow planifie, il ne calcule rien. `make batch` lance les mêmes fonctions sans lui |
| `CronDataIntervalTimetable` | `ds` est le début de l'intervalle, donc la veille. Avec `@daily`, Airflow 3 donne le jour du lancement ; un test montre les deux |
| Silver dédoublonne sur tous les champs, pas sur `tx_id` seul | Deux lignes de même `tx_id` mais de contenu différent restent visibles : le contrôle les refuse |
| Contrôle avec `retries=0` | Les mêmes données donneraient le même refus |
| Les programmes Gold revérifient le jour avant d'écrire | Le blocage tient aussi sans Airflow, ou si Silver change après le contrôle |
| Alertes ramenées à une ligne par transaction avant la jointure | Une transaction signalée par les deux règles compte une fois dans le nombre et le montant |
| `overwrite(jour = …)` | `overwritePartitions()` n'efface rien quand le jour devient vide |
| Un verrou commun à Silver et Gold, tâches à la suite | Un seul programme écrit à la fois ; une seule JVM en mémoire |
| Moyenne par jour, sur 7 jours, sans les jours refusés par le contrôle | La détection lit le jour le plus récent : relancer un ancien jour ne change pas ses seuils |
| Composants lancés par `airflow/lancer.sh`, pas `airflow standalone` | `standalone` ouvre un serveur de journaux sur toutes les interfaces (port 8793) et un triggerer inutile ici |

Contrôles : volume non nul, `tx_id` uniques, montants > 0, villes connues, 8 champs obligatoires présents.

Airflow : utilisateur `admin`, mot de passe généré au premier lancement dans `.airflow/simple_auth_manager_passwords.json.generated`, ignoré par git. Le DAG est en pause au départ. L'activer lance aussitôt le dernier jour terminé, puis un jour par nuit si Airflow tourne. Pour un lancement à la main, choisir comme *logical date* le jour à traiter : la valeur par défaut est aujourd'hui, un jour incomplet.

### Résultats (25/12/2026, données réelles du projet)

| Test | Résultat |
|---|---|
| DAG activé le 25/12 | `ds` = 2026-12-24, 4 tâches réussies en 1 min 03 s |
| Même jour relancé avec `make batch` | Gold identique : 6 lignes d'indicateurs, 500 moyennes |
| Indicateurs recalculés directement depuis Bronze | identiques |
| Montant négatif, vrai moteur Airflow, warehouse temporaire | contrôle `failed`, les deux tâches Gold `upstream_failed`, Gold non créé |

Le 24/12 : 49 200 transactions, 219 alertes montant et 499 alertes rafale, sur 717 transactions distinctes.

### Mémoire

Machine de 16 Go, dont 13,3 Go visibles par Linux, avec deux navigateurs ouverts et sans streaming.

| Élément | Mémoire |
|---|---|
| Kafka, 3 brokers | 0,8 Go |
| Cassandra | 0,4 Go (une partie peut être dans le swap) |
| Airflow au repos | 0,5 Go |
| Une tâche du DAG | 1,2 Go au plus |
| **Reste disponible, Airflow au repos** | **2,1 Go** |
| **Reste disponible, au minimum pendant le DAG** | **0,85 Go** |

Le swap de 8 Go était plein pendant la mesure. Fermer les navigateurs avant de lancer aussi l'historique et la détection.

## Évaluation (étape 6)

`make evaluation DATE=…` compare l'étiquette `fraude_injectee` de Silver aux alertes réellement envoyées, lues dans Bronze. C'est le seul programme qui utilise cette étiquette.

| Choix | Raison |
|---|---|
| Alertes réelles, pas recalculées | On évalue ce que la détection a envoyé, retards et relances compris |
| Seulement les paiements faits pendant que la détection tournait | Les autres n'ont pas pu être signalés à temps. La détection note ses périodes dans `checkpoints/detection_activite`, car Spark ne garde que ses 100 derniers lots |
| Amorçage exclu par son offset Kafka vide | Il n'est jamais passé par la détection |
| Intervalle de Wilson à 95 % | Il reste utile quand le rappel vaut 100 %, où l'intervalle classique aurait une largeur nulle |
| Rappel par transaction et par rafale | La règle attend le 6e paiement : les premiers d'une rafale sont toujours manqués, même si elle est détectée |
| Rafale : paiements étiquetés d'une carte espacés de moins de 60 s | Elle est détectée si au moins un paiement est signalé par la règle rafale. Une rafale coupée par la période n'est pas comptée |
| Fausse alerte « rafale légitime » déduite | Les paiements normaux d'une carte sont espacés d'au moins 14 s, donc 5 par minute au plus. Sans rafale frauduleuse dans la minute précédente, seule une rafale légitime peut déclencher la règle |
| Sensibilité calculée avec les fonctions de la détection | Seul le réglage change. Les règles en service gardent 10 et « plus de 5 », fixés par l'énoncé |
| Moyennes du dernier jour avant celui évalué | Ce sont celles que la détection lisait, pas celles que `make batch` calcule ensuite |
| Contrôle final | La règle actuelle recalculée doit redonner exactement les alertes envoyées ; tout écart est affiché |

### Résultats (25/12/2026, flux propre de 2 h)

150 971 paiements, tous retrouvés dans Bronze sans doublon ([capture](docs/captures/32-verifier-mesure.png)). Intervalles de confiance à 95 % entre crochets ([capture](docs/captures/33-evaluation-regles.png)).

| Règle | Vrais positifs | Fausses alertes | Fraudes manquées | Précision | Rappel |
|---|---|---|---|---|---|
| montant | 230 | 39 | 0 | 85,5 % [80,8 ; 89,2] | 100 % [98,4 ; 100] |
| rafale, par transaction | 642 | 451 | 338 | 58,7 % [55,8 ; 61,6] | 65,5 % [62,5 ; 68,4] |
| rafale, par rafale | 122 | | 0 | | 100 % [96,9 ; 100] |

Sensibilité ([capture](docs/captures/34-evaluation-sensibilite.png)), réglage en service en gras. Un seuil de 6 correspond à « plus de 5 ».

| Réglage | Précision | Rappel | Rappel par rafale |
|---|---|---|---|
| montant, facteur 8 | 79,3 % | 100 % | |
| **montant, facteur 10** | 85,5 % | 100 % | |
| montant, facteur 12 | 89,5 % | 93,0 % | |
| rafale, seuil 5 | 59,9 % | 78,2 % | 100 % |
| **rafale, seuil 6** | 58,7 % | 65,5 % | 100 % |
| rafale, seuil 7 | 57,8 % | 53,6 % | 100 % |
| rafale, seuil 8 | 55,8 % | 41,9 % | 100 % |

Contrôle : les alertes recalculées sont identiques aux alertes envoyées, pour les deux règles.

Latence mesurée sur 6 300 s du même flux, avec l'historique et Cassandra actifs ([capture](docs/captures/31-latence-2h.png)) :

| Règle | Alertes | p50 | p95 | max |
|---|---|---|---|---|
| montant | 237 | 1,15 s | 1,73 s | 7,36 s |
| rafale | 919 | 1,26 s | 1,82 s | 7,01 s |
| toutes | 1 156 | 1,25 s | **1,81 s** | **7,36 s** |

L'objectif p95 < 5 s est atteint. **Le maximum, lui, dépasse 5 s**, pour les deux règles : le délai de 5 s n'est donc pas garanti pour chaque alerte.

Cause des alertes à plus de 5 s, cherchée après coup dans les heures Kafka, Cassandra, Iceberg et le journal du système :

- **Constat :** sur tout le flux, 7 alertes sur 1 362 dépassent 5 s, en deux épisodes : une à 17:26:55 UTC (12,5 s, avant le début de `make latence`) et six de 17:29:28 à 17:29:31. Ensuite, le maximum est de 2,2 s sur 1 255 alertes.
- **Prouvé :** toute la machine a ralenti, car l'écriture Cassandra et le générateur ont pris du retard aux mêmes instants. Les moyennes n'ont pas changé pendant le flux, et les 241 écritures de l'historique, toutes les 30 s, ne coïncident pas avec ces deux seuls épisodes.
- **Hypothèse :** Chrome aurait pris le processeur ou la mémoire. Il se ferme à 17:26:57, puis tourne de 17:28:59 à 17:29:31, mais ni la charge ni le swap n'étaient enregistrés, et les lots Spark de ces minutes sont déjà purgés des checkpoints.

### Analyse critique

1. Sur 2 h de flux (150 971 paiements, 1 210 fraudes), les deux règles sont évaluées avec `fraude_injectee`, qu'elles ne lisent jamais.
2. La règle montant a une précision de 85,5 % et un rappel de 100 %.
3. Ce rappel est optimiste : le générateur injecte des montants d'au moins 11 fois la moyenne, donc toujours au-dessus du seuil de 10.
4. Avec un facteur 12, le rappel tombe déjà à 93 % ; une fraude à 9 fois la moyenne passerait inaperçue.
5. Ses 39 fausses alertes sont toutes de gros achats légitimes, que le montant seul ne permet pas de distinguer.
6. La règle rafale détecte les 122 rafales, mais seulement 65,5 % de leurs paiements, car elle attend le 6e.
7. Sa précision est de 58,7 %, mais 330 des 451 fausses alertes sont des paiements normaux d'une carte réellement attaquée.
8. Les 121 autres viennent de rafales légitimes, qui ressemblent en tout point à une fraude.
9. Augmenter le seuil n'aide pas : de 6 à 8, la précision passe de 58,7 à 55,8 % et le rappel de 65,5 à 41,9 %.
10. En production, nous enverrions une seule alerte par carte et par rafale, et nous validerions les règles sur de vraies données, car les nôtres sont simulées.

## Limites connues

- Les paiements d'une même rafale ne sont pas indépendants : pour cette règle, les intervalles par transaction sont trop étroits. Celui du rappel par rafale est plus fiable.
- L'évaluation porte sur des fraudes simulées : elle mesure les règles face à notre générateur, pas face à de vraies fraudes.
- Une rafale interrompue par l'arrêt du générateur, ou à cheval sur minuit UTC, est comptée comme une rafale plus courte.
- Relancer le générateur pendant la mesure rapproche des paiements normaux et peut créer de fausses rafales : faire la mesure en un seul lancement.

- Un paiement arrivé dans Bronze après 00:30 n'est pas dans le Gold de la veille : relancer `make batch` pour ce jour.
- Le contrôle est tout ou rien : une seule ligne invalide bloque la journée. Silver garde ce jour refusé ; ses lecteurs doivent en tenir compte.
- `tx_id` est contrôlé à l'intérieur d'un jour, pas entre deux jours.
- Relancer un ancien jour ne recalcule pas les moyennes des jours suivants.
- Airflow ne traite la nuit que s'il tourne. Avec `catchup=False`, il ne rattrape que le dernier jour manqué ; les autres se lancent avec `make batch`.
- Le fonctionnement simultané d'Airflow, de l'historique et de la détection n'a pas été mesuré.

- Avec un seul nœud et RF 1, une panne de Cassandra rend les lectures impossibles et la perte du disque efface la table. Elle se reconstruit depuis Kafka, qui garde 7 jours.
- Le TTL part de l'écriture, pas de `ts` : une transaction relue depuis Kafka reste 7 jours de plus.
- L'amorçage n'est pas dans Cassandra : il n'est écrit que dans Bronze.
- Un `TRUNCATE` fait à la main garde l'UUID de la table et n'est donc pas détecté. Utiliser `make reset`.
- Si Cassandra ne répond pas, la détection refuse de démarrer ; en marche, elle continue sans elle.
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

Le cahier des charges et le code des étapes 1 à 6 ont été rédigés avec Claude (Anthropic), à partir du cours. À compléter par le binôme : relecture, tests et modifications.
