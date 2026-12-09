# Lakehouse, Lambda ou Kappa : pourquoi ce choix

Le cahier des charges (§7.4) demande de justifier l'architecture retenue. Les trois options
traitent le meme probleme : analyser un corpus d'avis et servir des resultats.

| Critere | Lambda | Kappa | Lakehouse (retenu) |
|---|---|---|---|
| Nature de la donnee | historique et flux | flux continue | historique seul (avis 2006-2023) |
| Besoin de latence | secondes pour la couche rapide | secondes | aucune contrainte temps reel, traitements par lots |
| Place de MapReduce | couche batch, plus une couche streaming separee | remplace par un moteur de flux | couche de calcul batch, seul moteur du projet |
| Complexite | deux codes pour le meme calcul, deux chemins a maintenir | un seul code, mais moteur de flux obligatoire et rejeu par le log | un seul stockage, un seul code de calcul, une couche de tables |
| Compromis principal | duplication de la logique et des resultats a reconcilier | dependance forte a l'infrastructure de flux (Kafka), inadaptee a un corpus fige | pas de temps reel, mais schema, instantanes et lectures coherentes sur des fichiers ouverts |
| Cout d'exploitation | eleve (deux chaines) | moyen a eleve (cluster de flux) | faible : un cluster Hadoop mono-noeud et des fichiers Parquet |

## Pourquoi Lambda est ecarte

Le corpus est fige : il n'y a pas de flux d'avis a consommer en direct. Une architecture
Lambda imposerait d'ecrire deux fois le meme calcul, un chemin batch et un chemin rapide,
puis de verifier que les deux donnent le meme resultat. Ce cout n'apporte rien ici.

## Pourquoi Kappa est ecarte

Kappa suppose un journal de messages rejouable (Kafka) et un moteur de flux (Flink, Spark
Structured Streaming). Le projet doit montrer des jobs **MapReduce Java** : un moteur de flux
sortirait du perimetre et ajouterait un composant sans valeur pedagogique sur ce corpus.

## Pourquoi Lakehouse

- un seul stockage : des fichiers Parquet dans un entrepot ;
- une couche de tables (Apache Iceberg) qui apporte le schema, les instantanes, le suivi des
  fichiers et une lecture coherente, ce que Lambda et Kappa obtenaient par des bases separees ;
- plusieurs moteurs sur les memes tables : MapReduce pour le calcul, DuckDB pour le SQL ;
- pas de duplication de code : MR1, MR2 et MR3 forment l'unique chemin de calcul.

## Conclusion

Pour un corpus historique analyse par lots, le Lakehouse donne les garanties d'une table
(gestion des versions, lecture fiable) sans payer la duplication de Lambda ni l'infrastructure
de flux de Kappa. Lambda et Kappa redeviendraient pertinents si les avis arrivaient en continu
et devaient etre agreges en quelques secondes.
