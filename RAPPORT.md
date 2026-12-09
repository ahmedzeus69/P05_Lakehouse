# P05 — Analyse distribuée d'avis clients Amazon avec un Lakehouse

**Mastère 1 IA & Data Science — module Big Data**
Traitement MapReduce (Hadoop 3.4.1) et tables Apache Iceberg, restitues par DuckDB et Streamlit.
L'ensemble s'exécute dans Docker.

---

## 1. Contexte et objectif

Le cahier des charges demande d'analyser un corpus d'avis clients (catégorie *Appliances*
d'Amazon) avec trois traitements **MapReduce** écrits en Java, puis d'exposer les résultats
sous forme de **tables Iceberg** interrogeables en SQL, avec une restitution visuelle.

Deux questions guident le projet :

1. Quels **termes sont caractéristiques** d'un produit donné — fréquents chez lui, rares ailleurs ?
2. Comment évoluent le **volume d'avis** et la **note moyenne** d'un produit, mois par mois ?

Le projet couvre ainsi la chaîne complète : ingestion, nettoyage, traitement distribué,
stockage transactionnel, requêtes analytiques, restitution.

---

## 2. Données et échantillonnage

| Élément | Valeur |
|---|---|
| Source | Amazon Reviews 2023, catégorie *Appliances* (McAuley Lab, UC San Diego) |
| Archive | `review_categories/Appliances.jsonl.gz`, environ 270 Mo compressés |
| Lignes parcourues | 2 128 605 avis |
| Période couverte | 2006 – 2023 |

### 2.1 Pourquoi un échantillon

Le corpus complet reste manipulable, mais l'objectif pédagogique est de comparer deux volumes
de données. Plutôt que de prendre « les N premières lignes » — ce qui biaiserait fortement le
résultat (les fichiers sont souvent triés par produit ou par date) — on sélectionne les avis
par une **empreinte du produit** :

```
bucket(parent_asin) = int(sha1(parent_asin)[:8], 16) mod 100
lot dev        : bucket < 1   (1 produit sur 100)
lot validation : bucket < 2   (2 produits sur 100, sur-ensemble du lot dev)
```

Cette méthode est **déterministe**, sans biais d'ordre, et le lot `validation` contient
exactement le lot `dev` plus un lot complémentaire : les résultats sont donc comparables.

| Lot | Produits (bronze) | Avis (bronze) | Produits (silver) | Avis (silver) |
|---|---|---|---|---|
| dev | 937 | 24 355 | 932 | 23 580 |
| validation | 1 892 | 47 906 | 1 881 | 46 336 |

### 2.2 Minimisation des données personnelles (NF05)

Dès l'ingestion, les champs `user_id` et `images` sont **supprimés** : ils ne sont jamais
écrits sur disque, ni dans la couche bronze. Aucun identifiant d'utilisateur n'apparaît donc
dans les tables ni dans le tableau de bord.

---

## 3. Architecture

### 3.1 Lakehouse plutôt que Lambda / Kappa

Une architecture **Lambda** maintiendrait deux chemins de code (un batch et un temps réel)
pour le même calcul ; une architecture **Kappa** imposerait un moteur de flux pour un corpus
qui est, par nature, historique. Le choix retenu est une architecture **Lakehouse** :

- un seul stockage (fichiers Parquet) ;
- une couche de tables transactionnelle (Iceberg) qui apporte schéma, instantanés (*snapshots*),
  évolution de schéma et lecture cohérente ;
- des moteurs différents sur les mêmes tables : MapReduce pour le calcul massif,
  DuckDB pour l'interrogation analytique.

Comparaison détaillée des trois architectures (nature de la donnée, latence, place de
MapReduce, complexité, compromis) : `docs/lakehouse_vs_lambda_kappa.md`.

### 3.2 Trois couches

| Couche | Contenu | Format |
|---|---|---|
| **Bronze** | avis bruts filtrés par échantillonnage, sans données personnelles | JSON Lines |
| **Silver** | avis nettoyés, tokens, mois, classe de note | TSV, stocké dans HDFS |
| **Gold** | fréquences, TF-IDF, indicateurs mensuels | tables Iceberg (Parquet + métadonnées) |

### 3.3 Exécution dans Docker

Trois services, une seule image :

```
docker compose
├── hadoop      HDFS (9000 / UI 9870) + YARN (8032 / UI 8088), mono-nœud
├── pipeline    hadoop jar x3 sur YARN, chargement Iceberg, requêtes SQL
└── dashboard   Streamlit sur le port 8501
```

Les jobs sont lancés par la commande officielle `hadoop jar` et s'exécutent sur **YARN**,
pas en mode local. Les fichiers d'entrée et les sorties intermédiaires résident réellement
dans HDFS (volume nommé `p05-lakehouse_p05-hdfs`).

La couche bronze est déposée dans HDFS avant les jobs :
`/p05/bronze/<lot>/manifeste_bronze.json` (source, URL, empreinte SHA-256, date,
nombre de lignes) et `/p05/bronze/<lot>/<lot>.jsonl` (extrait brut).

---

## 4. Préparation de la couche silver

Le script `scripts/02_prepare_silver.py` applique une chaîne de nettoyage versionnée
(`nlp-v1`), dont l'empreinte `105b199a74505140` est enregistrée dans le manifeste :

- normalisation Unicode NFKC et passage en minuscules ;
- tokenisation par expression régulière (`\w+`) ;
- suppression des tokens de moins de 3 caractères et des tokens purement numériques ;
- suppression des mots vides anglais, **sauf les négations** (`not`, `never`, `no`, `none`,
  `nor`, `cannot`) qui portent du sens ;
- déduplication par `review_key`.

| Lot | Avis lus | Avis retenus | Taux | Rejets : texte vide/court | Rejets : doublons | Tokens |
|---|---|---|---|---|---|---|
| dev | 24 355 | 23 580 | 0,9682 | 491 | 284 | 462 004 |
| validation | 47 906 | 46 336 | 0,9672 | 1 036 | 534 | 890 633 |

Le taux de conservation est stable entre les deux lots (96,8 %), ce qui indique que le
nettoyage ne dépend pas du volume.

### 4.1 Nettoyage du texte (version `nlp-v2`)

Un audit préalable (`scripts/05_audit_qualite.py`) a montré que le corpus contient des
balises et des entités HTML, ainsi que des URL, dans les champs `title` et `text`.
Sans traitement, ces éléments produisent des tokens parasites (`div`, `span`, `amp`,
`com`) qui faussent le TF-IDF. La couche silver applique donc :

| Défaut détecté | Traitement | Avis concernés (dev / validation) |
|---|---|---|
| Balises HTML (`<br>`, `<p>`, `<span>`…) | suppression | 1 984 / 3 716 |
| Entités HTML (`&#34;`, `&amp;`, y compris doublement échappées) | décodage récursif (`html.unescape`) | 162 / 380 |
| URL (`http`, `https`, `www`) | suppression | 16 / 34 |
| Espaces multiples, caractères de contrôle | normalisation | environ 21 % des avis |
| Note non numérique ou non entière | rejet (`note_hors_bornes`) | 0 |
| `parent_asin` absent, avec espace ou trop court | rejet (`parent_asin_invalide`) | 0 |

Ces transformations sont tracées dans `manifeste_silver.json` (section
`transformations_appliquees`) et la version des règles est identifiée par l'empreinte
`205a9760879a19e9`. Leur effet est mesurable : 209 tokens en moins sur le lot dev et
433 sur le lot validation, soit 116 et 262 paires (produit, terme) qui disparaissent des
tables `gold`.

---

## 5. Les trois jobs MapReduce

### 5.1 MR1 — fréquences lexicales par produit

`p05.Mr1TermFrequencies`

| Étape | Clé | Valeur |
|---|---|---|
| Mapper | `(parent_asin, terme)` | `1` |
| Combiner | `(parent_asin, terme)` | somme locale |
| Reducer | `(parent_asin, terme)` | `tf_raw` global |

Sortie : `parent_asin \t terme \t tf_raw`.
Le **document** du TF-IDF est l'ensemble des avis d'un même produit, conformément au cahier
des charges. Le Combiner est utilisé parce que la somme est associative et commutative :
il réduit fortement le volume échangé pendant le *shuffle*.

### 5.2 MR2 — TF-IDF

`p05.Mr2TfIdf`, lancé avec `-Dp05.n=<nombre de produits>`

```
tfidf(produit, terme) = (1 + ln tf) · ln((N + 1) / (df + 1))
```

- `tf` : nombre d'occurrences du terme chez le produit (sortie de MR1) ;
- `df` : nombre de produits distincts contenant ce terme ;
- `N` : nombre de produits du lot (932 en dev, 1 881 en validation).

La forme `ln((N+1)/(df+1))` évite la division par zéro et pénalise les termes omniprésents.
Le job vérifie `df ≥ 1` et rejette les valeurs non finies : aucun `NaN` ne peut entrer en table.

### 5.3 MR3 — tendances mensuelles

`p05.Mr3MonthlyTrends`, indépendant de MR1 et MR2.

Le Mapper émet, pour chaque avis, une clé `(produit, mois)` et une valeur accumulable
`"1 \t note \t low \t neutral \t high"` ; le Combiner et le Reducer somment composante par
composante. Sortie : `produit \t mois \t avis \t note_moyenne \t low \t neutral \t high`.

Cette structure en accumulateurs permet de calculer une moyenne exacte sans stocker les notes
individuelles, et de conserver les effectifs par classe (1-2, 3, 4-5 étoiles) nécessaires aux
avertissements sur les faibles effectifs.

### 5.4 Organisation du code

Les trois classes implémentent `Tool` et sont lancées par `ToolRunner`, ce qui permet de
passer des options génériques (`-D`) tout en restant compatibles avec un cluster :

```
RUN=$(date -u +%Y%m%dT%H%M%SZ)
hadoop jar p05-jobs.jar p05.Mr1TermFrequencies /p05/silver/dev/tokens.tsv  /p05/gold/dev/$RUN/mr1_product_tf
hadoop jar p05-jobs.jar p05.Mr2TfIdf -Dp05.n=932                          /p05/gold/dev/$RUN/mr1_product_tf /p05/gold/dev/$RUN/mr2_product_tfidf
hadoop jar p05-jobs.jar p05.Mr3MonthlyTrends /p05/silver/dev/reviews.tsv  /p05/gold/dev/$RUN/mr3_product_month
```

Chaque exécution écrit dans un répertoire de **run id** neuf : aucun résultat précédent
n'est écrasé et deux exécutions restent comparables. Le job refuse aussi de démarrer si le
répertoire de sortie existe déjà (message `Sortie deja presente ... utiliser un nouveau run id`).
L'ordonnancement du script est explicite : MR1 et MR3 partent en parallèle, MR2 ne démarre
qu'après un MR1 réussi (code de sortie 0).

**Soumission à YARN.** `Jobs.configuration()` charge explicitement `mapred-site.xml` et
`yarn-site.xml` avec `addResource`. Sans cet appel, une `Configuration` construite par le
client ignore `mapred-site.xml` : `mapreduce.framework.name` n'est pas défini, la valeur par
défaut `local` s'applique et les jobs tournent dans la JVM du conteneur `pipeline`, sans
ResourceManager. Le correctif se vérifie de deux façons : les trois jobs apparaissent dans
`yarn application -list` (`MR1`, `MR2`, `MR3`, état `FINISHED` / `SUCCEEDED`) et le journal
contient `The url to track the job: http://hadoop:8088/proxy/application_...`.

**Partitioner.** Les trois jobs conservent le `HashPartitioner` par défaut, sans partitionner
personnalisé : la clé de chaque job est déjà la clé de regroupement — `(produit, terme)` pour
MR1, `terme` pour MR2 (le `df` exige tous les produits d'un terme dans le même Reducer),
`(produit, mois)` pour MR3. Un partitionnement par produit ne changerait que l'ordre de
sortie, pas les résultats, et n'apporte rien avec un seul Reducer.

**Lignes rejetées.** Chaque mapper compte ses rejets par motif (`LIGNE_INVALIDE`,
`NOTE_HORS_BORNES`, `DF_HORS_BORNES`, `POIDS_NON_FINI`, `INCOHERENCE_CLASSES`) et le nombre
est affiché à la fin du job : une ligne incorrecte est rejetée et visible, jamais traitée
en silence. Schémas des flux : `docs/mapreduce_flows.md`.

---

## 6. Chargement dans Apache Iceberg

`p05.LoadIceberg` joue le rôle du moteur compatible Iceberg : les sorties texte sont écrites
en Parquet via l'API Iceberg, puis ajoutées à la table par un **commit** (`AppendFiles`).

| Table | Schéma |
|---|---|
| `p05.silver.reviews` | `review_key`, `parent_asin`, `month`, `rating`, `n_tokens` |
| `p05.gold.product_terms` | `parent_asin`, `term`, `tf_raw`, `df`, `n_products`, `tfidf` |
| `p05.gold.product_month_metrics` | `parent_asin`, `month`, `reviews`, `avg_rating`, `low`, `neutral`, `high` |

Chaque table possède ses métadonnées JSON, ses manifestes Avro et ses fichiers Parquet :
c'est ce qui distingue une table Iceberg d'un simple dossier de Parquet.

| Lot | `silver.reviews` | `gold.product_terms` | `gold.product_month_metrics` | Snapshots |
|---|---|---|---|---|
| dev | 23 580 | 125 401 | 6 903 | 1 par table |
| validation | 46 336 | 252 733 | 14 183 | 1 par table |

---

## 7. Mesures (F10)

Temps relevés lors du run Docker (YARN, un nœud, poste portable) :

Run de référence : dev `20261209T023644Z`, validation `20261209T023916Z`
(jobs exécutés sur YARN, trois applications `SUCCEEDED`).

| Étape | dev | validation |
|---|---|---|
| MR1 — fréquences (en parallèle de MR3) | 41 s | 41 s |
| MR3 — tendances (en parallèle de MR1) | 41 s | 41 s |
| MR2 — TF-IDF (après succès de MR1) | 20 s | 20 s |
| Chargement Iceberg | 10 s | 13 s |
| Requêtes SQL | 2 s | 4 s |

Volumes en sortie (octets) :

| Sortie | dev | validation |
|---|---|---|
| `mr1_product_tf.tsv` | 2 530 432 | 5 094 986 |
| `mr2_product_tfidf.tsv` | 4 548 463 | 9 479 826 |
| `mr3_product_month.tsv` | 235 458 | 483 642 |
| `tokens.tsv` | 3 794 920 | 7 371 060 |
| `reviews.tsv` | 1 099 689 | 2 159 859 |
| `bronze/<lot>.jsonl` (HDFS) | 9 051 725 | 17 602 868 |
| Entrepôt Iceberg | 1 020 380 | 1 876 145 |

Tableau détaillé, avec volumes sur disque : `docs/benchmarks.md`.

**Lecture des temps.** Doubler le volume ne double pas les durées : sur ces tailles, le coût
dominant est le démarrage de l'ApplicationMaster et l'allocation des conteneurs YARN, pas le
traitement lui-même. Le même job lancé en mode local prend 9 à 11 s : l'écart mesure le coût
de l'ordonnancement. Aucun *speedup* n'est donc revendiqué : les mesures montrent la
faisabilité et le coût fixe du passage par YARN, pas une mise à l'échelle.

---

## 8. Requêtes SQL

Les tables sont interrogées par **DuckDB** avec l'extension `iceberg`
(`iceberg_scan('<warehouse>/<lot>/p05/...')`), donc directement sur les métadonnées Iceberg.

| Requête | Objet |
|---|---|
| Q1 | Top 10 des termes TF-IDF d'un produit (avec son effectif d'avis) |
| Q2 | Produits comptant au moins 20 avis, note moyenne et part de notes basses |
| Q3 | Tendance mensuelle d'un produit avec `LAG` (variation vs mois précédent) |
| Q4 | Inventaire du catalogue : nombre de lignes par table |

Exemple de résultat (Q1, lot validation, produit `B0C5PR3NWJ`, 4 570 avis) :

| terme | tf | df | tf-idf |
|---|---|---|---|
| mwf | 169 | 3 | 37,72 |
| waterdrop | 137 | 5 | 34,03 |
| nsf | 32 | 5 | 25,67 |
| tastes | 354 | 55 | 24,14 |
| chlorine | 51 | 17 | 22,93 |

Les termes obtenus sont cohérents avec la catégorie (filtres à eau) : le TF-IDF fait remonter
les marques et le vocabulaire propre au produit, pas les mots génériques.

---

## 9. Tests

Un **corpus jouet** de 9 avis inventés sur 3 produits (`scripts/00_toy_corpus.py`) sert de
référence : les valeurs attendues sont calculées à la main et codées en dur dans
`tests/test_jobs.py`.

Couverture : MR1 (fréquences), MR2 (valeurs TF-IDF exactes, par exemple `quiet` = 1,454647
pour le produit P1 et `delivery` = 0,603733 pour P3), MR3 (profils mensuels, cohérence
`low + neutral + high = avis`), chargement Iceberg (nombre de lignes, un snapshot par table).

Dernière exécution : **30/30 vérifications OK**, sur le jar reconstruit le 9 décembre 2026
(`target/p05-jobs.jar`, copié depuis l'image Docker).

Les deux lots ont aussi été rejoués le 9 décembre 2026 sur YARN : code de sortie 0, compteurs
de rejet à zéro, lignes `gold` identiques aux valeurs du rapport.

---

## 10. Restitution

Le tableau de bord Streamlit (`dashboard/app.py`) lit **uniquement** les tables Iceberg.
Il propose :

- une **option de langue** français / anglais (français par défaut) ;
- le choix du lot (`dev` / `validation`) ;
- un seuil de support (20 avis par défaut) qui masque les produits trop peu commentés ;
- cinq onglets : vue d'ensemble, termes du produit, tendance mensuelle, requêtes SQL,
  catalogue Iceberg.

Sept captures du tableau de bord servent de support de présentation
(`presentation/captures/`), avec un texte de commentaire par capture
(`presentation/legende_captures.md`). Les anciennes captures restent dans
`rapport/screenshots/`.

Conformément au cahier des charges :

- les **effectifs** accompagnent chaque résultat (nombre d'avis du produit, nombre de mois) ;
- un **avertissement** s'affiche dès qu'un produit passe sous le seuil de 20 avis, et les mois
  comptant moins de 5 avis sont signalés ;
- la nuance est explicite : les classes 1-2 / 3 / 4-5 étoiles sont des **classes de note**,
  pas une analyse de sentiment ; un TF-IDF élevé signale un terme caractéristique, pas une
  opinion.

---

## 11. Limites et biais

1. **Échantillon.** Un produit sur cent : les conclusions portent sur cet échantillon, pas sur
   tout le catalogue Amazon. L'échantillonnage par empreinte évite le biais d'ordre mais reste
   un choix pédagogique.
2. **Volume.** Les lots font quelques dizaines de milliers d'avis : les temps mesurés
   traduisent surtout le coût de l'ordonnancement, pas la parallélisation à grande échelle.
3. **Sentiment.** Aucune analyse de sentiment n'est revendiquée : les notes sont agrégées,
   les textes ne sont pas classés.
4. **Langue.** Le corpus est en anglais ; les mots vides et la tokenisation sont réglés pour
   l'anglais.
5. **Mois incomplets.** Les mois de début et de fin de période peuvent être partiels ; les
   mois sans avis sont absents des tables (ce ne sont pas des notes nulles).
6. **Causalité.** Une évolution de la note moyenne ne démontre aucune cause commerciale.

---

## 12. Conclusion et pistes

Le projet démontre une chaîne complète : trois jobs MapReduce Java natifs exécutés sur YARN,
un stockage Lakehouse en tables Iceberg, des requêtes SQL analytiques et une restitution
lisible, le tout reproductible dans Docker en quatre commandes.

Pistes d'extension :

- ajouter un job de cooccurrence (produits achetés ensemble) ;
- partitionner la table `product_month_metrics` par année dans Iceberg ;
- comparer les temps avec un second nœud YARN pour mesurer réellement la mise à l'échelle ;
- exposer les tables à un moteur supplémentaire (Trino, Spark SQL) pour vérifier
  l'interopérabilité du format.

---

## 13. Annexes

### 13.1 Commandes

```bash
docker compose build                     # construire l'image
docker compose up -d hadoop              # démarrer le cluster
docker compose run --rm pipeline         # pipeline complet (lot dev)
LOT=validation docker compose run --rm pipeline
docker compose up -d dashboard           # http://localhost:8501
```

### 13.2 Arborescence

```
P05_Lakehouse/
├── Dockerfile, docker-compose.yml, .dockerignore
├── GUIDE.md                        guide d'utilisation
├── RAPPORT.md                      ce document
├── pom.xml                         Hadoop 3.4.1, Iceberg 1.6.1
├── src/main/java/p05/              Jobs, Mr1, Mr2, Mr3, LoadIceberg
├── scripts/                        bronze, silver, pipeline, SQL, corpus jouet
├── dashboard/app.py                tableau de bord bilingue
├── tests/test_jobs.py              30 vérifications sur corpus jouet
├── docs/                           benchmarks, flux MapReduce, choix Lakehouse
├── presentation/                   captures de présentation + légendes
├── docker/                         configuration HDFS / YARN
├── rapport/                        rapport Word et anciennes captures
└── data/                           bronze, silver, gold, warehouse, logs
```

### 13.3 Traçabilité

- `data/bronze/manifeste_bronze.json` : source, méthode d'échantillonnage, dates, champs retirés.
- `data/silver/<lot>/manifeste_silver.json` : paramètres NLP, empreinte, taux de conservation.
- `data/silver/<lot>/anomalies.csv` : rejets par motif.
- `data/logs/` : pipeline, SQL, temps et volumes par étape.

---

## 14. Vérification finale (9 décembre 2026)

Contrôles exécutés sur l'état livré, après reconstruction de l'image :

| Contrôle | Résultat |
|---|---|
| Compilation Maven et image Docker | succès (`p05-lakehouse:1.0`) |
| Version Java dans le conteneur | Temurin 17.0.21.1 |
| Versions Hadoop / Iceberg (`pom.xml`) | 3.4.1 / 1.6.1 |
| Classes Java | 5 (`Jobs`, `Mr1TermFrequencies`, `Mr2TfIdf`, `Mr3MonthlyTrends`, `LoadIceberg`) |
| Commentaires dans le code Java | aucun (`//`, `/*`, `*`) |
| Caractères non ASCII dans le code Java | aucun (messages sans accent) |
| Exécution des jobs | sur YARN, 3 applications `FINISHED` / `SUCCEEDED` par lot |
| Pipeline lot dev | code de sortie 0, run `20261209T023644Z` |
| Pipeline lot validation | code de sortie 0, run `20261209T023916Z` |
| Compteurs de rejet (MR1, MR2, MR3) | 0 pour chaque motif |
| `gold.product_terms` / `gold.product_month_metrics` | 125 401 / 6 903 (dev), 252 733 / 14 183 (validation) |
| `silver.reviews` | 23 580 (dev), 46 336 (validation) |
| Tests de référence | 30/30 |
| Tableau de bord | HTTP 200 sur le port 8501, 5 onglets, FR et EN |
| Emojis dans les 6 documents Markdown | 0 |
