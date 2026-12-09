# Légendes des captures du tableau de bord

Captures : `presentation/captures/`. Toutes prises sur le tableau de bord réel,
données issues des tables Apache Iceberg, lot `dev` sauf mention contraire.

---

## 1. `01_vue_ensemble.png` — Vue d'ensemble, lot dev

**Titre de slide** : Tableau de bord — vue d'ensemble (lot dev)

**Ce que l'on voit** : en-tête, 5 indicateurs (23 580 avis, 932 produits,
125 401 termes indexés, note moyenne 4.12 / 5, période 2007-2023), les produits
les plus commentés, la distribution des notes et la note moyenne par mois.

**À dire** : le tableau de bord ne lit que les tables Iceberg produites par le
pipeline, avec DuckDB. Les termes affichés sont des termes caractéristiques, pas
une mesure de sentiment. Les 4.12 / 5 et la distribution haute (18 069 avis 4-5)
montrent un biais positif classique des avis Amazon : c'est pourquoi le projet
analyse les termes et non la satisfaction.

**Source** : `docker compose run --rm pipeline` (lot dev), puis `docker compose up -d dashboard`.

---

## 2. `02_termes_produit.png` — Termes du produit

**Titre de slide** : Termes caractéristiques d'un produit (TF-IDF)

**Ce que l'on voit** : pour le produit B07NVPJ82G (4 118 avis), le top 15 des
termes par TF-IDF à gauche, et le détail des scores (TF, DF, N) à droite.

**À dire** : un TF-IDF élevé signifie « fréquent chez ce produit, rare chez les
autres ». C'est le résultat de MR1 (fréquences) puis MR2 (TF-IDF), deux jobs
MapReduce chaînés. La case « Ignorer les références » retire les termes qui
contiennent des chiffres (références de pièces), pour garder des mots lisibles.

**Source** : `gold/product_terms` (MR1 + MR2).

---

## 3. `03_tendance_mensuelle.png` — Tendance mensuelle

**Titre de slide** : Évolution mensuelle d'un produit

**Ce que l'on voit** : volume d'avis par mois (barres) et note moyenne par mois
(courbe, axe de droite) pour le produit sélectionné, puis le tableau détaillé
(mois, avis, note moyenne, notes 1-2, 3, 4-5).

**À dire** : le résultat vient de MR3 (agrégats produit × mois). Les mois sans
avis sont absents de la table : ce ne sont pas des notes nulles. Le tableau de
bord signale les mois qui comptent moins de 5 avis, car un point sur peu d'avis
n'est pas fiable.

**Source** : `gold/product_month_metrics` (MR3).

---

## 4. `04_requetes_sql.png` — Requêtes SQL

**Titre de slide** : Requêtes SQL exécutées sur les tables Iceberg

**Ce que l'on voit** : les trois requêtes (Q1 top 10 TF-IDF, Q2 produits avec au
moins 20 avis, Q3 tendance mensuelle avec variation) avec leur SQL visible et
leur résultat.

**À dire** : c'est la preuve que la restitution interroge bien des tables
Iceberg (`iceberg_scan`), pas des fichiers CSV. Les mêmes requêtes sont dans
`scripts/04_sql_queries.py`, lancées par le pipeline pour contrôle.

**Source** : `scripts/04_sql_queries.py` et le tableau de bord (DuckDB, extension `iceberg`).

---

## 5. `05_catalogue_iceberg.png` — Catalogue Iceberg

**Titre de slide** : Catalogue Iceberg — métadonnées et fichiers

**Ce que l'on voit** : les 3 tables avec leur nombre de lignes et d'instantanés
(`silver.reviews` 23 580, `gold.product_terms` 125 401,
`gold.product_month_metrics` 6 903), puis les fichiers réels de la table
`gold.product_terms` (Parquet, métadonnées JSON et Avro, `version-hint.text`).

**À dire** : chaque exécution crée un instantané : la table garde son historique.
Ce sont de vraies tables Iceberg sur disque, pas une base externe.

**Source** : `data/warehouse/dev/p05/` (volume monté).

---

## 6. `06_lot_validation.png` — Lot validation

**Titre de slide** : Changement d'échelle — lot validation

**Ce que l'on voit** : les mêmes vues sur le lot validation : 46 336 avis,
1 881 produits, 252 733 termes, note moyenne 4.18 / 5, période 2006-2023.

**À dire** : le même code tourne sur les deux lots, sans modification. Le volume
double (23 580 → 46 336 avis) et les tendances restent proches (baisse lente de
la note moyenne, forte part de notes 4-5). C'est le test de montée en charge du
projet.

**Source** : `LOT=validation docker compose run --rm pipeline`.

---

## 7. `07_version_anglaise.png` — Version anglaise

**Titre de slide** : Interface bilingue (français / anglais)

**Ce que l'on voit** : la même vue d'ensemble en anglais, avec les libellés, les
titres de graphiques et les séparateurs de milliers au format anglais
(23,580 au lieu de 23 580).

**À dire** : tout le texte affiché passe par un dictionnaire de traductions
(`TEXTES` dans `dashboard/app.py`). Aucune chaîne n'est écrite en dur dans les
graphiques.

**Source** : `dashboard/app.py`, sélecteur « Langue / Language ».
