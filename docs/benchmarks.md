# Mesures : lot dev et lot validation

Valeurs relevees lors du dernier passage du pipeline dans Docker (YARN mono-noeud, un poste
portable). Dev : run `20261209T023644Z`. Validation : run `20261209T023916Z`. Les trois jobs
sont des applications YARN (`application_1796783829936_0001` a `_0006`, etat `SUCCEEDED`).

## Volume traite

| Indicateur | dev | validation |
|---|---|---|
| Avis lus (bronze) | 24 355 | 47 906 |
| Avis retenus (silver) | 23 580 | 46 336 |
| Produits distincts | 932 | 1 881 |
| Tokens produits | 462 004 | 890 633 |
| Lignes `gold.product_terms` | 125 401 | 252 733 |
| Lignes `gold.product_month_metrics` | 6 903 | 14 183 |

## Temps par etape (secondes)

| Etape | dev | validation |
|---|---|---|
| MR1 - frequences (en parallele de MR3) | 41 | 41 |
| MR3 - tendances (en parallele de MR1) | 41 | 41 |
| MR2 - TF-IDF (apres MR1) | 20 | 20 |
| Chargement Iceberg | 10 | 13 |
| Requetes SQL DuckDB | 2 | 4 |

MR1 et MR3 partent ensemble : leur duree mesure l'attente du conteneur et la fin du job le
plus lent, pas une somme. MR2 attend la fin de MR1, puis tourne seul. Une execution
precedente en mode local donnait 9 a 11 s par job : le passage sur YARN ajoute le demarrage
de l'ApplicationMaster et l'allocation des conteneurs.

## Tailles sur disque (octets)

| Sortie | emplacement | dev | validation |
|---|---|---|---|
| `bronze/<lot>.jsonl` | HDFS | 9 051 725 | 17 602 868 |
| `manifeste_bronze.json` | HDFS | 1 074 | 1 074 |
| `tokens.tsv` | HDFS | 3 794 920 | 7 371 060 |
| `reviews.tsv` | HDFS | 1 099 689 | 2 159 859 |
| `mr1_product_tf` | HDFS | 2 530 432 | 5 094 986 |
| `mr2_product_tfidf` | HDFS | 4 548 463 | 9 479 826 |
| `mr3_product_month` | HDFS | 235 458 | 483 642 |
| Entrepot Iceberg | disque local | 1 020 380 | 1 876 145 |

## Lecture

Doubler le volume double les lignes produites, mais pas les durees : le cout fixe du
demarrage des conteneurs YARN et des JVM (plusieurs secondes par job) domine a cette
echelle. Deux jobs lances en parallele sur un seul noeud se disputent la meme memoire, ce
qui explique des durees proches d'un job seul.

Aucun gain de performance n'est revendique ici : ces mesures montrent la faisabilite et le
cout d'ordonnancement, pas une mise a l'echelle.

## Reproduire

```bash
docker compose up -d hadoop
docker compose run --rm pipeline
LOT=validation docker compose run --rm pipeline
```

Fichiers bruts : `data/logs/temps_docker_<lot>.csv`, `data/logs/volumes_docker_<lot>.csv`,
`data/logs/03_pipeline_docker_<lot>.log`.
