"""Etape 4 - Requetes SQL sur les tables Apache Iceberg (moteur DuckDB).

DuckDB lit directement les metadonnees Iceberg (extension `iceberg`) : ce sont
bien les tables iceberg, pas de simples CSV.

Usage : py -3 scripts/04_sql_queries.py [dev|validation]
"""

from __future__ import annotations

import os
import sys

import duckdb

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOT = sys.argv[1] if len(sys.argv) > 1 else "dev"
ENTREPOT = os.path.join(RACINE, "data", "warehouse", LOT, "p05")
TERMES = os.path.join(ENTREPOT, "gold", "product_terms").replace("\\", "/")
MOIS = os.path.join(ENTREPOT, "gold", "product_month_metrics").replace("\\", "/")
AVIS = os.path.join(ENTREPOT, "silver", "reviews").replace("\\", "/")

Q_TOP_TERMES = f"""
-- Q1 : Top-10 des termes caracteristiques d'un produit (TF-IDF)
WITH soutien AS (
    SELECT parent_asin, SUM(reviews) AS n_avis
    FROM iceberg_scan('{MOIS}')
    GROUP BY parent_asin
)
SELECT t.term, t.tf_raw, t.df, ROUND(t.tfidf, 4) AS tfidf, s.n_avis
FROM iceberg_scan('{TERMES}') t
JOIN soutien s USING (parent_asin)
WHERE t.parent_asin = ?
ORDER BY t.tfidf DESC, t.term ASC
LIMIT 10
"""

Q_PRODUITS = f"""
-- Q2 : produits les plus commentes (support >= 20 avis), avec note moyenne
SELECT parent_asin,
       SUM(reviews)                              AS avis,
       ROUND(SUM(avg_rating * reviews) / SUM(reviews), 3) AS note_moyenne,
       ROUND(1.0 * SUM(low) / SUM(reviews), 3)   AS part_notes_basses,
       COUNT(*)                                  AS mois_observes
FROM iceberg_scan('{MOIS}')
GROUP BY parent_asin
HAVING SUM(reviews) >= 20
ORDER BY avis DESC, parent_asin
LIMIT 15
"""

Q_TENDANCE = f"""
-- Q3 : evolution mensuelle des notes d'un produit (+ variation vs mois precedent)
SELECT month,
       reviews,
       ROUND(avg_rating, 2) AS note_moyenne,
       low, neutral, high,
       ROUND(avg_rating - LAG(avg_rating) OVER (ORDER BY month), 3) AS variation
FROM iceberg_scan('{MOIS}')
WHERE parent_asin = ?
ORDER BY month
"""

Q_CATALOGUE = f"""
-- Q4 : preuve de lecture Iceberg (instantanes = snapshots de la table)
SELECT 'gold.product_terms' AS table_iceberg, COUNT(*) AS lignes
FROM iceberg_scan('{TERMES}')
UNION ALL
SELECT 'gold.product_month_metrics', COUNT(*)
FROM iceberg_scan('{MOIS}')
UNION ALL
SELECT 'silver.reviews', COUNT(*)
FROM iceberg_scan('{AVIS}')
"""


def main() -> int:
    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")

    meilleur = con.execute(
        f"""SELECT parent_asin FROM iceberg_scan('{MOIS}')
            GROUP BY parent_asin ORDER BY SUM(reviews) DESC, parent_asin LIMIT 1"""
    ).fetchone()[0]

    sorties = []
    for titre, requete, params in [
        (f"Q1 - Top-10 des termes TF-IDF du produit {meilleur}", Q_TOP_TERMES, [meilleur]),
        ("Q2 - Produits les plus commentes (>= 20 avis)", Q_PRODUITS, []),
        (f"Q3 - Tendance mensuelle du produit {meilleur}", Q_TENDANCE, [meilleur]),
        ("Q4 - Inventaire du catalogue Iceberg", Q_CATALOGUE, []),
    ]:
        resultat = con.execute(requete, params).df()
        bloc = [f"\n{'=' * 78}\n== {titre}\n{'=' * 78}",
                requete.strip(), "", resultat.to_string(index=False)]
        texte = "\n".join(bloc)
        print(texte)
        sorties.append(texte)

    os.makedirs(os.path.join(RACINE, "data", "logs"), exist_ok=True)
    chemin = os.path.join(RACINE, "data", "logs", f"sql_{LOT}.txt")
    with open(chemin, "w", encoding="utf-8") as f:
        f.write("\n".join(sorties) + "\n")
    print(f"\n[SQL] resultats enregistres dans {chemin}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
