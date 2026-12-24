-- Appliqué par make up. Relançable : IF NOT EXISTS ne touche pas aux données.
-- TP : un seul nœud, donc RF 1. Production : {'dc_tanger': 3}.
CREATE KEYSPACE IF NOT EXISTS paytanja
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1};

-- Une table par question : « les 20 dernières transactions d'une carte ».
-- carte_id : une partition par carte, donc une lecture ne touche qu'un nœud (et ses répliques).
-- ts DESC  : les plus récentes sont en tête de partition, LIMIT 20 s'arrête là.
-- tx_id    : distingue deux paiements de même ts ; rejouer un lot réécrit la même ligne.
CREATE TABLE IF NOT EXISTS paytanja.transactions_par_carte (
  carte_id      text,
  ts            timestamp,
  tx_id         text,
  montant       decimal,
  commercant_id text,
  ville         text,
  PRIMARY KEY ((carte_id), ts, tx_id)
) WITH CLUSTERING ORDER BY (ts DESC, tx_id ASC)
  AND default_time_to_live = 604800;  -- 7 jours à partir de l'écriture
