"""Etape 2 - Zone SILVER : controle, normalisation et preparation NLP.

Entree  : data/bronze/<lot>.jsonl  (ou data/toy/avis_toy.jsonl pour les tests)
Sorties : data/silver/<lot>/reviews.tsv   -> MR3
          data/silver/<lot>/tokens.tsv    -> MR1
          data/silver/<lot>/anomalies.csv -> journal des rejets par motif
          data/silver/<lot>/manifeste_silver.json

Le "document" du TF-IDF est l'ensemble des avis nettoyes d'un produit
(parent_asin) : les tokens de tous ses avis sont donc mis bout a bout.

Usage : py -3 scripts/02_prepare_silver.py --lot dev|validation|toy
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import html
import json
import os
import re
import time
import unicodedata
from collections import Counter

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE = os.path.join(RACINE, "data", "bronze")
SILVER = os.path.join(RACINE, "data", "silver")
TOY = os.path.join(RACINE, "data", "toy")

# --- Regles NLP v2 (versionnees : le hash est ecrit dans le manifeste) ------
VERSION_NLP = "nlp-v2"
LONGUEUR_MIN = 3
NEGATIONS = {"not", "no", "never", "nor", "none", "cannot"}
STOPWORDS = set("""
a about above after again against all am an and any are as at be because been
before being below between both but by can could did do does doing down during
each few for from further had has have having he her here hers herself him
himself his how i if in into is it its itself just me more most my much my
myself of off on once only or other our ours ourselves out over own same she
should so some such than that the their theirs them themselves then there these
they this those through to too under until up very was we were what when where
which while who whom why will with would you your yours yourself yourselves
also get got one use used using really quite bit lot even still back
""".split())

PARAMS_NLP = {
    "version": VERSION_NLP,
    "minuscules": True,
    "normalisation_unicode": "NFKC",
    "entites_html": "decodees, y compris les doubles echappements (&amp;#34;)",
    "balises_html": "supprimees (<br>, <p>, <span> ...)",
    "urls": "supprimees (http, https, www)",
    "espaces": "normalises, caracteres de controle retires",
    "notes": "numeriques, valeur entiere entre 1 et 5",
    "identifiant_produit": "parent_asin nettoye, sans espace interne",
    "tokenisation": "caracteres alphanumeriques uniquement (regex \\w+)",
    "longueur_minimale": LONGUEUR_MIN,
    "stopwords_anglaises": sorted(STOPWORDS),
    "negations_conservees": sorted(NEGATIONS),
    "nombres": "supprimes (tokens purement numeriques)",
    "document_tfidf": "tous les avis d'un meme parent_asin",
}

MOTIF = re.compile(r"[a-z0-9]+")
URL = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
BALISE = re.compile(r"<\s*/?\s*[a-z][^>]*>", re.IGNORECASE)
ESPACES = re.compile(r"\s+")
ENTITE = re.compile(r"&(?:amp|quot|lt|gt|nbsp|#\d+|#x[0-9a-f]+);", re.IGNORECASE)


def empreinte_parametres() -> str:
    return hashlib.sha256(
        json.dumps(PARAMS_NLP, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()[:16]


def nettoyer_texte(texte: str) -> str:
    """Entites HTML, balises, URL, caracteres de controle et espaces.

    Les avis Amazon contiennent des balises (<br>, <p>) et des entites
    (&#34;, &amp;) qui produiraient des tokens parasites ("div", "amp",
    "com") et fausseraient le TF-IDF : on nettoie donc le texte avant la
    tokenisation.
    """
    # certains champs sont doublement echappes (&amp;#34;)
    for _ in range(2):
        texte = html.unescape(texte)
    texte = BALISE.sub(" ", texte)
    texte = URL.sub(" ", texte)
    texte = "".join(c for c in texte if c.isprintable() or c in "\n\t")
    return ESPACES.sub(" ", texte).strip()


def nettoyer(texte: str) -> list[str]:
    """Minuscules -> NFKC -> tokens alphanumeriques -> stopwords/nombres/longueur."""
    texte = unicodedata.normalize("NFKC", texte).lower()
    tokens = []
    for token in MOTIF.findall(texte):
        if token in NEGATIONS:
            tokens.append(token)          # negation : jamais supprimee
            continue
        if token.isdigit():
            continue                      # nombres seuls : hors sujet
        if len(token) < LONGUEUR_MIN:
            continue                      # mots trop courts
        if token in STOPWORDS:
            continue
        tokens.append(token)
    return tokens


def mois(timestamp) -> str | None:
    """Horodatage Unix (s ou ms) -> AAAA-MM. None si invalide."""
    if not isinstance(timestamp, (int, float)) or timestamp <= 0:
        return None
    secondes = timestamp / 1000.0 if timestamp > 10 ** 11 else float(timestamp)
    try:
        struct = time.gmtime(secondes)
    except (OverflowError, OSError, ValueError):
        return None
    if struct.tm_year < 1995 or struct.tm_year > 2030:
        return None
    return f"{struct.tm_year:04d}-{struct.tm_mon:02d}"


def fichier_entree(lot: str) -> str:
    if lot == "toy":
        return os.path.join(TOY, "avis_toy.jsonl")
    return os.path.join(BRONZE, f"{lot}.jsonl")


def main() -> int:
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--lot", default="dev", choices=["dev", "validation", "toy"])
    args = parseur.parse_args()
    lot = args.lot

    sortie = os.path.join(SILVER, lot)
    os.makedirs(sortie, exist_ok=True)

    anomalies = Counter()
    transformations = Counter()
    vus: set[str] = set()
    produits: set[str] = set()
    mois_vus: set[str] = set()
    total_lignes = 0
    total_tokens = 0
    avis_ecrits = 0

    with open(fichier_entree(lot), encoding="utf-8") as source, \
            open(os.path.join(sortie, "reviews.tsv"), "w", encoding="utf-8", newline="") as reviews, \
            open(os.path.join(sortie, "tokens.tsv"), "w", encoding="utf-8", newline="") as tokens:

        for ligne in source:
            total_lignes += 1
            ligne = ligne.strip()
            if not ligne:
                anomalies["ligne_vide"] += 1
                continue
            try:
                avis = json.loads(ligne)
            except json.JSONDecodeError:
                anomalies["json_invalide"] += 1
                continue

            parent = avis.get("parent_asin")
            if not isinstance(parent, str) or not parent.strip():
                anomalies["parent_asin_absent"] += 1
                continue
            parent = parent.strip()
            if len(parent) < 3 or any(c.isspace() for c in parent):
                anomalies["parent_asin_invalide"] += 1
                continue

            note = avis.get("rating")
            if isinstance(note, bool) or not isinstance(note, (int, float)):
                anomalies["note_absente_ou_non_numerique"] += 1
                continue
            note = float(note)
            if not note.is_integer() or not (1 <= note <= 5):
                anomalies["note_hors_bornes"] += 1
                continue

            date = mois(avis.get("timestamp"))
            if date is None:
                anomalies["date_invalide"] += 1
                continue

            texte_brut = " ".join(str(avis.get(k) or "") for k in ("title", "text"))
            if ENTITE.search(texte_brut):
                transformations["entites_html_decodees"] += 1
            if BALISE.search(texte_brut):
                transformations["balises_html_supprimees"] += 1
            if URL.search(texte_brut):
                transformations["urls_supprimees"] += 1
            texte = nettoyer_texte(texte_brut)
            jetons = nettoyer(texte)
            if len(jetons) < 3:
                anomalies["texte_vide_ou_trop_court"] += 1
                continue

            # identifiant technique stable d'avis (documente, sans user_id)
            base = f"{parent}|{avis.get('timestamp')}|{avis.get('asin')}|{texte[:200]}"
            review_key = hashlib.sha1(base.encode("utf-8")).hexdigest()[:20]
            if review_key in vus:
                anomalies["doublon"] += 1
                continue
            vus.add(review_key)

            produits.add(parent)
            mois_vus.add(date)
            avis_ecrits += 1
            total_tokens += len(jetons)

            reviews.write(f"{review_key}\t{parent}\t{date}\t{note}\t{len(jetons)}\n")
            tokens.write(f"{review_key}\t{parent}\t{' '.join(jetons)}\n")

    with open(os.path.join(sortie, "anomalies.csv"), "w", encoding="utf-8", newline="") as f:
        ecrivain = csv.writer(f, delimiter=";")
        ecrivain.writerow(["motif", "nombre"])
        for motif, nombre in sorted(anomalies.items(), key=lambda x: -x[1]):
            ecrivain.writerow([motif, nombre])
        ecrivain.writerow(["TOTAL_REJETS", sum(anomalies.values())])

    manifeste = {
        "lot": lot,
        "fichier_entree": os.path.relpath(fichier_entree(lot), RACINE).replace("\\", "/"),
        "lignes_lues": total_lignes,
        "avis_retenus": avis_ecrits,
        "taux_conservation": round(avis_ecrits / total_lignes, 4) if total_lignes else 0,
        "produits_distincts": len(produits),
        "N_produits_pour_idf": len(produits),
        "tokens_total": total_tokens,
        "mois_couverts": [min(mois_vus), max(mois_vus)] if mois_vus else [],
        "rejets_par_motif": dict(anomalies),
        "transformations_appliquees": dict(transformations),
        "version_nlp": VERSION_NLP,
        "empreinte_parametres_nlp": empreinte_parametres(),
        "parametres_nlp": PARAMS_NLP,
        "date_preparation": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    with open(os.path.join(sortie, "manifeste_silver.json"), "w", encoding="utf-8") as f:
        json.dump(manifeste, f, indent=2, ensure_ascii=False)

    print(f"[silver:{lot}] lignes lues={total_lignes} avis retenus={avis_ecrits} "
          f"produits={len(produits)} tokens={total_tokens}")
    print(f"[silver:{lot}] taux de conservation={manifeste['taux_conservation']}")
    print(f"[silver:{lot}] rejets={sum(anomalies.values())} {dict(anomalies)}")
    print(f"[silver:{lot}] transformations={dict(transformations)}")
    print(f"[silver:{lot}] N (produits pour l'IDF)={manifeste['N_produits_pour_idf']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
