"""Ecrit les metadonnees de la couche gold (parametres NLP, source, filtre).

Usage : py -3 scripts/06_manifeste_gold.py --lot dev --run 20261209T101500Z --sortie data/gold/dev/<run>/manifeste_gold.properties
"""

from __future__ import annotations

import argparse
import json
import os
import time

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main() -> int:
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--lot", required=True)
    parseur.add_argument("--run", required=True)
    parseur.add_argument("--sortie", required=True)
    args = parseur.parse_args()

    with open(os.path.join(RACINE, "data", "silver", args.lot, "manifeste_silver.json"), encoding="utf-8") as f:
        silver = json.load(f)
    with open(os.path.join(RACINE, "data", "bronze", "manifeste_bronze.json"), encoding="utf-8") as f:
        bronze = json.load(f)

    params = silver["parametres_nlp"]
    seuil = bronze["lots"][args.lot]["seuil_bucket"]

    lignes = {
        "p05.lot": args.lot,
        "p05.run_id": args.run,
        "p05.source": bronze["source"],
        "p05.source_url": bronze["url_archive"],
        "p05.filtre": f"{bronze['methode_selection']} ; seuil={seuil}",
        "p05.nlp_version": silver["version_nlp"],
        "p05.nlp_empreinte": silver["empreinte_parametres_nlp"],
        "p05.stopwords": params["stopwords_anglaises"],
        "p05.negations_conservees": params["negations_conservees"],
        "p05.longueur_minimale": params["longueur_minimale"],
        "p05.avis_silver": silver["avis_retenus"],
        "p05.produits_silver": silver["produits_distincts"],
        "p05.n_pour_idf": silver["N_produits_pour_idf"],
        "p05.date_chargement": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    lignes["p05.stopwords"] = ",".join(params["stopwords_anglaises"])
    lignes["p05.negations_conservees"] = ",".join(params["negations_conservees"])

    with open(args.sortie, "w", encoding="utf-8") as f:
        for cle, valeur in lignes.items():
            f.write(f"{cle}={valeur}\n")
    print(f"[gold] metadonnees ecrites : {args.sortie} ({len(lignes)} proprietes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
