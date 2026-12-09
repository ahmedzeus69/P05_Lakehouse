# Guide d'utilisation — P05 Lakehouse

Ce guide explique **comment le projet fonctionne** et **comment le lancer**.
Tout s'exécute dans Docker : aucun Java, Hadoop ni Python n'est à installer sur le poste.

---

## 1. Ce que fait le projet

On analyse les avis clients Amazon de la catégorie *Appliances* pour répondre à deux questions :

1. Quels termes sont **caractéristiques** d'un produit donné (fréquents chez lui, rares ailleurs) ?
2. Comment évoluent le **volume d'avis** et la **note moyenne** d'un produit mois par mois ?

Le traitement suit une architecture **Lakehouse** en trois couches :

| Couche | Contenu | Technologie |
|---|---|---|
| Bronze | avis bruts filtrés (échantillon déterministe), sans `user_id` ni `images` | JSON Lines |
| Silver | avis nettoyés, tokens, champs dérivés (mois, classe de note) | TSV sur HDFS |
| Gold | agrégats : fréquences, TF-IDF, indicateurs mensuels | tables **Apache Iceberg** (Parquet + métadonnées) |

La restitution se fait dans un tableau de bord Streamlit qui interroge les tables Iceberg
avec DuckDB (extension `iceberg`) — ce sont bien les tables, pas des CSV.

---

## 2. Architecture Docker

```
docker compose
├── hadoop       cluster mono-nœud : HDFS (9000, UI 9870) + YARN (8032, UI 8088)
├── pipeline     client Hadoop : hadoop jar x3, chargement Iceberg, requêtes SQL
└── dashboard    Streamlit sur le port 8501 (lit data/warehouse/<lot>/p05)
```

- Le stockage HDFS vit dans le **volume nommé** `p05-lakehouse_p05-hdfs`.
- Les sorties utiles sont rapatriées dans le dossier `data/` du projet (volume monté).
- Le conteneur `pipeline` et `dashboard` utilisent la **même image** que `hadoop` :
  une seule compilation suffit.

---

## 3. Prérequis

- Docker Desktop installé et démarré (mode Linux).
- Environ 8 Go d'espace libre (images + volume HDFS).
- Les ports 8501, 9870 et 8088 libres.

---

## 4. Démarrage rapide

Depuis le dossier `P05_Lakehouse` :

```bash
# 1. construire l'image (Maven + Hadoop + Python), une seule fois
docker compose build

# 2. démarrer le cluster Hadoop
docker compose up -d hadoop

# 3. exécuter le pipeline complet sur le lot de démonstration
docker compose run --rm pipeline

# 4. démarrer le tableau de bord
docker compose up -d dashboard
```

Puis ouvrir <http://localhost:8501>.

Pour le lot élargi (validation) :

```bash
LOT=validation docker compose run --rm pipeline
```

> Le lot `validation` est un sur-ensemble du lot `dev` : les deux jeux sont produits par
> le même tirage déterministe, ce qui permet de comparer les résultats à volume variable.

---

## 5. Déroulé du pipeline

Le script `scripts/03_run_pipeline_docker.sh` exécute six étapes :

| Étape | Traitement | Sortie |
|---|---|---|
| 0 | attente du NameNode | — |
| 1 | préparation Silver (`scripts/02_prepare_silver.py`) : nettoyage et tokenisation | `data/silver/<lot>/` |
| 2 | contrôle de cohérence (manifeste silver vs fichiers) | — |
| 3 | dépôt dans HDFS (manifeste bronze + extrait, TSV silver) | `/p05/bronze/<lot>/`, `/p05/silver/<lot>/` |
| 4 | **MR1** et **MR3** en parallèle | `/p05/gold/<lot>/<run_id>/mr1_product_tf`, `.../mr3_product_month` |
| 5 | **MR2** — TF-IDF, après succès de MR1 | `/p05/gold/<lot>/<run_id>/mr2_product_tfidf` |
| 6 | rapatriement, chargement Iceberg, requêtes SQL | `data/warehouse/<lot>/p05/` |

Le run id est un horodatage UTC (`P05_RUN_ID` pour le choisir). Chaque exécution écrit dans un
répertoire neuf, donc aucun résultat précédent n'est écrasé. Si le manifeste silver et les
fichiers produits ne concordent pas, le pipeline s'arrête avant de lancer les jobs.

### Nettoyage appliqué (couche Silver)

- rejet des lignes invalides : JSON cassé, `parent_asin` absent ou suspect, note hors de
  1 à 5 (et non entière), date incohérente, texte de moins de 3 mots utiles ;
- suppression des doublons (empreinte stable de l'avis) ;
- décodage des entités HTML (`&#34;`, `&amp;`, y compris doublement échappées) ;
- suppression des balises HTML (`<br>`, `<p>`, `<span>`…) et des URL ;
- normalisation des espaces et retrait des caractères de contrôle ;
- minuscules, normalisation Unicode NFKC, tokens alphanumériques, retrait des mots vides
  anglais **sauf les négations**, retrait des nombres et des mots de moins de 3 lettres.

Le script d'audit `scripts/05_audit_qualite.py` mesure ces défauts sur la couche bronze
avant nettoyage :

```bash
py -3 scripts/05_audit_qualite.py --lot dev
```

Les trois traitements sont de vrais jobs **Hadoop MapReduce** lancés par
`hadoop jar /opt/p05/p05-jobs.jar p05.Mr1TermFrequencies ...` et exécutés sur **YARN** :

- MR1 : `Mapper ((produit, terme), 1)` → `Combiner` (somme locale) → `Reducer` (somme globale).
- MR2 : `tfidf = (1 + ln tf) · ln((N + 1) / (df + 1))`, `N` fourni par `-Dp05.n=<produits>`.
- MR3 : accumule par `(produit, mois)` le nombre d'avis, la somme des notes et les
  effectifs par classe (1-2, 3, 4-5 étoiles).

Formules et conventions détaillées : voir `RAPPORT.md` (section 5, « Les trois jobs MapReduce »).

---

## 6. Tableau de bord

Onglets disponibles :

1. **Vue d'ensemble** — produits les plus commentés, distribution des notes, note moyenne mensuelle.
2. **Termes du produit** — top 15 des termes par TF-IDF et tableau des scores.
3. **Tendance mensuelle** — volume d'avis et note moyenne mois par mois.
4. **Requêtes SQL** — les requêtes DuckDB réellement exécutées, avec leur résultat.
5. **Catalogue Iceberg** — nombre de lignes, d'instantanés (snapshots) et fichiers de la table.

Réglages de la barre latérale :

- **Langue / Language** : `Français` (par défaut) ou `English`.
- **Lot de données** : `dev` ou `validation`.
- **Seuil de support** : masque les produits ayant moins de N avis (20 par défaut, cf. cahier
  des charges). Un avertissement s'affiche si un produit reste sous le seuil.
- **Ignorer les références** : retire les termes contenant des chiffres (références produit).

> Les classes 1-2 / 3 / 4-5 étoiles sont des **classes de note**, pas une analyse de
> sentiment prouvée. Les termes affichés sont caractéristiques, pas positifs ou négatifs.

---

## 7. Où trouver les résultats

```
data/
├── bronze/            échantillon extrait (manifeste + JSONL)
├── silver/<lot>/      reviews.tsv, tokens.tsv, manifeste_silver.json, anomalies.csv
├── gold/<lot>/<run_id>/  sorties MapReduce (.tsv), manifeste_gold.properties
├── warehouse/<lot>/   tables Iceberg (metadata/ + data/*.parquet)
└── logs/              pipeline, SQL, temps et volumes par étape
```

Documents d'appui :

- `docs/lakehouse_vs_lambda_kappa.md` — pourquoi un Lakehouse plutôt que Lambda ou Kappa ;
- `docs/mapreduce_flows.md` — flux des trois jobs, justification du Combiner, décision Partitioner ;
- `docs/benchmarks.md` — temps et volumes mesurés, lot dev et lot validation.

Supports de présentation :

- `presentation/captures/` — sept captures du tableau de bord (5 onglets, lot validation,
  version anglaise) ;
- `presentation/legende_captures.md` — texte de commentaire pour chaque capture ;
- `rapport/screenshots/` — anciennes captures et `rapport/P05_realisation_pas_a_pas.docx`.

Mesures de temps et de volumes :

- `data/logs/temps_docker_<lot>.csv` (MR1, MR2, MR3, Iceberg, SQL)
- `data/logs/volumes_docker_<lot>.csv` (octets dans HDFS et dans l'entrepôt)
- `data/logs/sql_<lot>.txt` (résultats des requêtes Q1 à Q4)

---

## 8. Vérifier le projet

```bash
py -3 tests/test_jobs.py                 # 30 vérifications sur le corpus jouet
docker exec p05-hadoop yarn node -list   # 1 nœud YARN RUNNING
docker exec p05-hadoop yarn application -list -appStates ALL   # les 3 jobs MR1, MR2, MR3
```

Les jobs doivent apparaître en `FINISHED` / `SUCCEEDED`. Si le journal affiche
`job_local...` au lieu de `application_...`, les jobs ont tourné en mode local : la
configuration `mapred-site.xml` n'a pas été lue.

---

## 9. Commandes utiles

```bash
docker compose ps                      # état des services
docker compose logs -f hadoop          # journaux du cluster
docker compose logs -f dashboard       # journaux Streamlit
docker compose down                    # arrêter (les données HDFS sont conservées)
docker compose down -v                 # arrêter ET vider le volume HDFS
docker exec p05-hadoop hdfs dfs -ls -h /p05/gold/dev   # inspecter HDFS
docker exec p05-hadoop yarn node -list                 # nœuds YARN
```

Interfaces web : NameNode <http://localhost:9870>, ResourceManager <http://localhost:8088>.

---

## 10. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `port is already allocated` | 8501, 9870 ou 8088 déjà utilisé | arrêter le service local ou changer le port dans `docker-compose.yml` |
| Le conteneur `hadoop` redémarre en boucle | volume HDFS corrompu après arrêt brutal | `docker compose down -v` puis `docker compose up -d hadoop` |
| `ERREUR : /p05/gold/... existe deja` | run id déjà utilisé | relancer sans forcer `P05_RUN_ID`, ou choisir un autre identifiant |
| `ERREUR : le manifeste et les fichiers silver ne concordent pas` | préparation interrompue ou fichier modifié | relancer le pipeline ; supprimer `data/silver/<lot>` au besoin |
| Le tableau de bord affiche « Aucun produit ne dépasse le seuil » | pipeline non exécuté | `docker compose run --rm pipeline` |
| `no space left on device` | disque plein (images + cache Docker) | `docker builder prune -af` puis redémarrer Docker Desktop |
| Le journal affiche `job_local...` | `mapred-site.xml` non chargé par le client | vérifier que `Jobs.configuration()` ajoute `mapred-site.xml` et `yarn-site.xml`, puis reconstruire l'image |
| Le dashboard ne voit pas les données | entrepôt écrit depuis un autre OS | relancer le pipeline dans Docker (il repart d'un entrepôt propre) |

---

## 11. Nettoyage complet

```bash
docker compose down -v            # conteneurs + volume HDFS
docker image rm p05-lakehouse:1.0 # image du projet
docker builder prune -af          # cache de build
```
