"""Etape 1 - Zone BRONZE : extraction deterministe du corpus Appliances.

Source : Amazon Reviews'23 (McAuley Lab, UC San Diego)
         https://amazon-reviews-2023.github.io/main.html
Archive : review_categories/Appliances.jsonl.gz  (~270 Mo compresse)

Principe : on ne garde PAS les premieres lignes (biais d'ordre). On calcule
une empreinte sha1 de `parent_asin` et on garde un produit sur cent :
    bucket = int(sha1(parent_asin)[:8], 16) % 100
Lots :
    dev        : bucket < 1  (petit lot de developpement / demonstration)
    validation : bucket < 2  (lot plus grand, sur-ensemble du lot dev)

Chaque avis garde est reecrit tel quel SAUF `user_id` et `images` qui sont
retires des l'entree (minimisation des donnees personnelles, NF05).

Sorties :
    data/bronze/dev.jsonl
    data/bronze/validation.jsonl
    data/bronze/manifeste_bronze.json
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import sys
import tempfile
import time
import urllib.request

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE = os.path.join(RACINE, "data", "bronze")

URL = ("https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/"
       "review_categories/Appliances.jsonl.gz")

# Seuils des lots (sur 100 produits)
LOTS = {"dev": 1, "validation": 2}

CHAMPS_RETIRES = ("images", "user_id")


def bucket(parent_asin: str) -> int:
    return int(hashlib.sha1(parent_asin.encode("utf-8")).hexdigest()[:8], 16) % 100


def sha256(chemin: str) -> str | None:
    if not os.path.exists(chemin):
        return None
    empreinte = hashlib.sha256()
    with open(chemin, "rb") as f:
        for bloc in iter(lambda: f.read(1024 * 1024), b""):
            empreinte.update(bloc)
    return empreinte.hexdigest()


def taille_attendue() -> int:
    requete = urllib.request.Request(URL, method="HEAD")
    with urllib.request.urlopen(requete, timeout=60) as reponse:
        return int(reponse.headers.get("Content-Length", 0))


def telecharger(destination: str) -> None:
    """Telechargement reprenable : une coupure reseau ne fait pas tout perdre."""
    attendu = taille_attendue()
    if os.path.exists(destination) and os.path.getsize(destination) == attendu:
        print(f"[bronze] archive deja complete : {destination} ({attendu} octets)")
        return
    print(f"[bronze] telechargement {URL} ({attendu / 1024 / 1024:.0f} Mo)")
    debut = time.time()
    for essai in range(1, 21):
        deja = os.path.getsize(destination) if os.path.exists(destination) else 0
        if deja >= attendu:
            break
        requete = urllib.request.Request(URL)
        if deja:
            requete.add_header("Range", f"bytes={deja}-")
        try:
            with urllib.request.urlopen(requete, timeout=120) as reponse, \
                    open(destination, "ab") as sortie:
                total = deja
                while True:
                    bloc = reponse.read(1024 * 1024)
                    if not bloc:
                        break
                    sortie.write(bloc)
                    total += len(bloc)
            print(f"[bronze]   {(os.path.getsize(destination)) / 1024 / 1024:.0f} Mo")
        except Exception as erreur:  # connexion coupee : on reprend
            print(f"[bronze]   coupure ({erreur!r}), reprise a "
                  f"{os.path.getsize(destination) / 1024 / 1024:.0f} Mo (essai {essai})")
            time.sleep(2)
    taille = os.path.getsize(destination)
    if taille != attendu:
        raise SystemExit(f"Telechargement incomplet : {taille} / {attendu} octets")
    print(f"[bronze] archive complete : {taille} octets en {time.time() - debut:.1f} s")


def main() -> int:
    os.makedirs(BRONZE, exist_ok=True)
    archive = os.path.join(tempfile.gettempdir(), "Appliances.jsonl.gz")
    telecharger(archive)

    fichiers = {nom: open(os.path.join(BRONZE, f"{nom}.jsonl"), "w", encoding="utf-8")
                for nom in LOTS}

    lignes_lues = 0
    produits = {}          # parent_asin -> bucket (pour le manifeste)
    compteurs = {nom: 0 for nom in LOTS}
    dates = {"min": None, "max": None}

    with gzip.open(archive, "rt", encoding="utf-8", errors="replace") as source:
        for ligne in source:
            lignes_lues += 1
            ligne = ligne.strip()
            if not ligne:
                continue
            try:
                avis = json.loads(ligne)
            except json.JSONDecodeError:
                continue
            parent = avis.get("parent_asin")
            if not parent:
                continue
            b = bucket(parent)
            if b >= max(LOTS.values()):
                continue

            produits[parent] = produits.get(parent, b)
            for nom, seuil in LOTS.items():
                if b < seuil:
                    propre = {k: v for k, v in avis.items() if k not in CHAMPS_RETIRES}
                    fichiers[nom].write(json.dumps(propre, ensure_ascii=False) + "\n")
                    compteurs[nom] += 1

            horodatage = avis.get("timestamp")
            if isinstance(horodatage, (int, float)) and horodatage > 0:
                # certains exports sont en millisecondes : on verifie l'unite reelle
                secondes = horodatage / 1000.0 if horodatage > 10 ** 11 else float(horodatage)
                annee = time.gmtime(secondes).tm_year
                dates["min"] = annee if dates["min"] is None else min(dates["min"], annee)
                dates["max"] = annee if dates["max"] is None else max(dates["max"], annee)

            if lignes_lues % 250000 == 0:
                print(f"[bronze] {lignes_lues} lignes lues, "
                      f"dev={compteurs['dev']} validation={compteurs['validation']}")

    for f in fichiers.values():
        f.close()

    manifeste = {
        "source": "Amazon Reviews 2023 - Appliances (McAuley Lab, UCSD)",
        "url_archive": URL,
        "methode_selection": "sha1(parent_asin)[:8] mod 100 < seuil du lot",
        "lots": {nom: {"seuil_bucket": seuil, "produits": sum(1 for b in produits.values() if b < seuil),
                       "avis": compteurs[nom]} for nom, seuil in LOTS.items()},
        "lignes_lues": lignes_lues,
        "sha256_archive": sha256(archive),
        "sha256_lots": {nom: sha256(os.path.join(BRONZE, f"{nom}.jsonl")) for nom in LOTS},
        "champs_retires_a_l_ingestion": list(CHAMPS_RETIRES),
        "annees_couvertes": dates,
        "date_extraction": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "note": "user_id et images ne sont jamais conserves (minimisation NF05).",
    }
    with open(os.path.join(BRONZE, "manifeste_bronze.json"), "w", encoding="utf-8") as f:
        json.dump(manifeste, f, indent=2, ensure_ascii=False)

    print("[bronze] terminee")
    print(json.dumps(manifeste["lots"], indent=2, ensure_ascii=False))
    print(f"[bronze] lignes lues : {lignes_lues}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
