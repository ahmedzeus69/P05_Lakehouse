"""Etape 0 - Corpus jouet de controle (T03 / T04 / T05).

Genere data/toy/avis_toy.jsonl : 9 avis inventes sur 3 produits fictifs.
Ces avis ne proviennent PAS du jeu Amazon : ils servent uniquement a verifier
a la main que les trois jobs produisent les valeurs attendues.

Structure voulue :
  B0TOY0001 : parle surtout de "quiet", "motor", "reliable"
  B0TOY0002 : parle de "battery", "heat"
  B0TOY0003 : parle de "suction" et de "delivery" (terme commun avec 0001)
-> "delivery" doit avoir df = 2, "battery" df = 1 : utile pour verifier l'IDF.
"""

from __future__ import annotations

import calendar
import json
import os
import time

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SORTIE = os.path.join(RACINE, "data", "toy")

# (parent_asin, mois, note, titre, texte)
AVIS = [
    ("B0TOY0001", "2023-01", 5, "Très silencieux", "Very quiet motor and reliable delivery"),
    ("B0TOY0001", "2023-01", 4, "Bon moteur", "Quiet motor reliable"),
    ("B0TOY0001", "2023-03", 2, "Panne", "Not quiet noisy motor broke quickly"),
    ("B0TOY0002", "2023-02", 5, "Chauffe vite", "Great battery heat quick"),
    ("B0TOY0002", "2023-02", 3, "Moyen", "Battery average heat"),
    ("B0TOY0002", "2023-04", 1, "Déçu", "Battery died heat smell"),
    ("B0TOY0003", "2023-03", 5, "Puissant", "Strong suction delivery fast"),
    ("B0TOY0003", "2023-03", 2, "Faible", "Weak suction delivery slow"),
    ("B0TOY0003", "2023-05", 4, "Correct", "Suction fine delivery"),
]


def horodatage(mois: str) -> int:
    """AAAA-MM -> timestamp Unix (secondes) au 15 du mois."""
    annee, m = (int(x) for x in mois.split("-"))
    return calendar.timegm((annee, m, 15, 12, 0, 0, 0, 0, 0))


def main() -> int:
    os.makedirs(SORTIE, exist_ok=True)
    chemin = os.path.join(SORTIE, "avis_toy.jsonl")
    with open(chemin, "w", encoding="utf-8") as f:
        for i, (parent, mois, note, titre, texte) in enumerate(AVIS, start=1):
            f.write(json.dumps({
                "parent_asin": parent,
                "asin": parent + "-V1",
                "rating": float(note),
                "title": titre,
                "text": texte,
                "timestamp": horodatage(mois),
                "verified_purchase": True,
                "helpful_vote": 0,
                "review_key_attendu": f"TOY{i:02d}",
            }, ensure_ascii=False) + "\n")
    print(f"[toy] {len(AVIS)} avis ecrits dans {chemin}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
