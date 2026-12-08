"""Etape 5 - Audit qualite de la couche bronze avant nettoyage.

Ce script ne modifie rien : il mesure, sur le fichier bronze d'un lot, la
presence des defauts que la couche silver doit traiter (entites HTML,
balises, URL, caracteres de controle, notes non entieres, identifiants
suspects). Il sert de preuve dans le rapport.

Usage : py -3 scripts/05_audit_qualite.py --lot dev
        python3 scripts/05_audit_qualite.py --lot validation
"""

from __future__ import annotations

import argparse
import json
import os
import re
from collections import Counter

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE = os.path.join(RACINE, "data", "bronze")

MOTIFS = {
    "entites_html": re.compile(r"&(amp|quot|lt|gt|#\d+|#x[0-9a-f]+);", re.I),
    "balises_html": re.compile(r"<\s*/?\s*(br|p|span|div|b|i|ul|li)\b", re.I),
    "urls": re.compile(r"https?://|www\.", re.I),
    "caracteres_controle": re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]"),
    "echappement_double": re.compile(r"&amp;#\d+;"),
    "espaces_multiples": re.compile(r"  +"),
}


def main() -> int:
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--lot", default="dev", choices=["dev", "validation", "toy"])
    args = parseur.parse_args()

    if args.lot == "toy":
        chemin = os.path.join(RACINE, "data", "toy", "avis_toy.jsonl")
    else:
        chemin = os.path.join(BRONZE, f"{args.lot}.jsonl")

    compteur = Counter()
    exemples: dict[str, str] = {}
    notes = Counter()
    total = 0

    with open(chemin, encoding="utf-8") as fichier:
        for ligne in fichier:
            ligne = ligne.strip()
            if not ligne:
                continue
            total += 1
            avis = json.loads(ligne)
            texte = f"{avis.get('title') or ''} {avis.get('text') or ''}"
            for nom, motif in MOTIFS.items():
                if motif.search(texte):
                    compteur[nom] += 1
                    exemples.setdefault(nom, texte[:120])
            note = avis.get("rating")
            if not isinstance(note, int) or isinstance(note, bool):
                compteur["note_non_entier"] += 1
                notes[str(note)] += 1
            parent = avis.get("parent_asin")
            if not isinstance(parent, str) or parent != parent.strip() or len(parent) < 3:
                compteur["parent_asin_suspect"] += 1
            if not (avis.get("title") or "").strip() and not (avis.get("text") or "").strip():
                compteur["titre_et_texte_vides"] += 1

    print(f"[audit] lot={args.lot} lignes={total}")
    for nom, nombre in compteur.most_common():
        print(f"[audit]   {nom:22s} {nombre:8d}  ({100 * nombre / total:5.2f} %)")
    if notes:
        print(f"[audit]   notes non entieres : {dict(notes.most_common(5))}")
    for nom, exemple in exemples.items():
        print(f"[audit]   exemple {nom} : {exemple!r}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
