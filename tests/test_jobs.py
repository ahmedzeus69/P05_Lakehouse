"""Tests de reference (T03, T04, T05) sur le corpus jouet.

Methode : on execute les vrais jobs Java sur data/toy, puis on recalcule les
resultats avec une implementation Python independante et volontairement naive
(boucles + dictionnaires). Les valeurs attendues sont comparees
  - a la main pour quelques cas (constantes ci-dessous),
  - a l'implementation de reference pour l'ensemble.

Usage : py -3 tests/test_jobs.py
"""

from __future__ import annotations

import json
import math
import os
import shutil
import subprocess
import sys

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
JAR = os.path.join(RACINE, "target", "p05-jobs.jar")
TOY = os.path.join(RACINE, "data", "toy")

# --- Valeurs attendues calculees a la main sur le corpus jouet -------------
# N = 3 produits ; idf(quiet) = ln(4/2) ; idf(delivery) = ln(4/3)
TFIDF_QUIET_P1 = (1 + math.log(3)) * math.log(4 / 2)
TFIDF_DELIVERY_P3 = (1 + math.log(3)) * math.log(4 / 3)

ATTENDU_TF = {
    ("B0TOY0001", "quiet"): 3,
    ("B0TOY0001", "delivery"): 1,
    ("B0TOY0003", "delivery"): 3,
    ("B0TOY0002", "battery"): 3,
}
ATTENDU_DF = {"quiet": 1, "delivery": 2, "battery": 1, "suction": 1}
ATTENDU_MOIS = {
    ("B0TOY0001", "2023-01"): (2, 4.5, 0, 0, 2),
    ("B0TOY0001", "2023-03"): (1, 2.0, 1, 0, 0),
    ("B0TOY0003", "2023-03"): (2, 3.5, 1, 0, 1),
}

echecs: list[str] = []
verifications = 0

# Sous Windows, Hadoop exige winutils.exe (voir README, section "Environnement")
ENV = dict(os.environ)
WINUTILS = os.path.join(RACINE, ".tools", "hadoop-winutils")
if os.path.isdir(WINUTILS):
    ENV["HADOOP_HOME"] = WINUTILS
    ENV["PATH"] = os.path.join(WINUTILS, "bin") + os.pathsep + ENV.get("PATH", "")


def verifier(condition: bool, message: str) -> None:
    global verifications
    verifications += 1
    if condition:
        print(f"  OK   {message}")
    else:
        print(f"  ECHEC {message}")
        echecs.append(message)


def lancer(*args: str) -> None:
    resultat = subprocess.run(args, cwd=RACINE, capture_output=True, text=True, env=ENV)
    if resultat.returncode != 0:
        print(resultat.stdout[-3000:])
        print(resultat.stderr[-3000:])
        raise SystemExit(f"Commande en echec : {' '.join(args)}")


def lire_tsv(chemin: str) -> list[list[str]]:
    with open(chemin, encoding="utf-8") as f:
        return [ligne.rstrip("\n").split("\t") for ligne in f if ligne.strip()]


def main() -> int:
    if not os.path.exists(JAR):
        raise SystemExit("Jar absent : lancer d'abord mvn package")
    gold = os.path.join(RACINE, "data", "gold", "toy")
    shutil.rmtree(gold, ignore_errors=True)

    print("== Preparation du corpus jouet")
    lancer(sys.executable, os.path.join(RACINE, "scripts", "00_toy_corpus.py"))
    lancer(sys.executable, os.path.join(RACINE, "scripts", "02_prepare_silver.py"), "--lot", "toy")

    base = "file:///" + RACINE.replace("\\", "/")
    print("== Execution de MR1, MR2, MR3 sur le corpus jouet")
    lancer("java", "-cp", JAR, "p05.Mr1TermFrequencies",
           f"{base}/data/silver/toy/tokens.tsv", f"{base}/data/gold/toy/mr1_product_tf")
    lancer("java", "-cp", JAR, "p05.Mr2TfIdf", "-Dp05.n=3",
           f"{base}/data/gold/toy/mr1_product_tf", f"{base}/data/gold/toy/mr2_product_tfidf")
    lancer("java", "-cp", JAR, "p05.Mr3MonthlyTrends",
           f"{base}/data/silver/toy/reviews.tsv", f"{base}/data/gold/toy/mr3_product_month")

    def sortie(nom: str) -> list[list[str]]:
        dossier = os.path.join(gold, nom)
        lignes: list[list[str]] = []
        for fichier in sorted(os.listdir(dossier)):
            if fichier.startswith("part-"):
                lignes.extend(lire_tsv(os.path.join(dossier, fichier)))
        return lignes

    mr1 = {(c[0], c[1]): int(c[2]) for c in sortie("mr1_product_tf")}
    mr2 = {(c[0], c[1]): (int(c[2]), int(c[3]), int(c[4]), float(c[5]))
           for c in sortie("mr2_product_tfidf")}
    mr3 = {(c[0], c[1]): (int(c[2]), float(c[3]), int(c[4]), int(c[5]), int(c[6]))
           for c in sortie("mr3_product_month")}

    # ---------- implementation de reference (Python naif) ------------------
    tokens = lire_tsv(os.path.join(RACINE, "data", "silver", "toy", "tokens.tsv"))
    reference_tf: dict[tuple[str, str], int] = {}
    tokens_par_produit: dict[str, int] = {}
    for _cle, parent, texte in tokens:
        jetons = texte.split()
        tokens_par_produit[parent] = tokens_par_produit.get(parent, 0) + len(jetons)
        for jeton in jetons:
            reference_tf[(parent, jeton)] = reference_tf.get((parent, jeton), 0) + 1
    n = len({p for _c, p, _t in tokens})
    reference_df: dict[str, int] = {}
    for (_p, terme) in reference_tf:
        reference_df[terme] = reference_df.get(terme, 0) + 1

    print("\n== T03 - MR1 : frequences")
    verifier(mr1 == reference_tf, f"toutes les frequences sont exactes ({len(mr1)} paires produit-terme)")
    for (parent, terme), attendu in ATTENDU_TF.items():
        verifier(mr1.get((parent, terme)) == attendu,
                 f"tf({parent},{terme}) = {attendu} (obtenu {mr1.get((parent, terme))})")
    for produit, total in tokens_par_produit.items():
        somme = sum(v for (p, _t), v in mr1.items() if p == produit)
        verifier(somme == total, f"somme des tf de {produit} = nombre de tokens ({total})")

    print("\n== T04 - MR2 : DF, N et TF-IDF")
    verifier(n == 3, f"N = nombre de produits distincts = 3 (obtenu {n})")
    for terme, attendu in ATTENDU_DF.items():
        df = mr2[( "B0TOY0001", terme)][1] if ("B0TOY0001", terme) in mr2 else None
        if df is None:
            df = next(v[1] for (_p, t), v in mr2.items() if t == terme)
        verifier(df == attendu, f"df({terme}) = {attendu} (obtenu {df})")
    verifier(all(1 <= v[1] <= v[2] for v in mr2.values()), "1 <= df <= N pour toutes les lignes")
    verifier(all(math.isfinite(v[3]) for v in mr2.values()), "aucun poids NaN ou infini")
    verifier(abs(mr2[("B0TOY0001", "quiet")][3] - TFIDF_QUIET_P1) < 1e-5,
             f"tfidf(quiet,P1) = {TFIDF_QUIET_P1:.6f}")
    verifier(abs(mr2[("B0TOY0003", "delivery")][3] - TFIDF_DELIVERY_P3) < 1e-5,
             f"tfidf(delivery,P3) = {TFIDF_DELIVERY_P3:.6f}")
    verifier(mr2[("B0TOY0001", "quiet")][3] > mr2[("B0TOY0001", "delivery")][3],
             "quiet (df=1) pese plus que delivery (df=2) pour P1")

    print("\n== T06 - integration : aplatissement des sorties")
    for nom, tsv in (("mr1_product_tf", "mr1_product_tf.tsv"),
                     ("mr2_product_tfidf", "mr2_product_tfidf.tsv"),
                     ("mr3_product_month", "mr3_product_month.tsv")):
        lignes_part = sortie(nom)
        with open(os.path.join(gold, tsv), "w", encoding="utf-8") as f:
            for ligne in lignes_part:
                f.write("\t".join(ligne) + "\n")
        verifier(len(lignes_part) > 0, f"{tsv} genere ({len(lignes_part)} lignes)")

    print("\n== T05 - MR3 : profils mensuels")
    for (produit, mois), attendu in ATTENDU_MOIS.items():
        verifier(mr3.get((produit, mois)) == attendu,
                 f"{produit} {mois} = {attendu} (obtenu {mr3.get((produit, mois))})")
    verifier(all(v[0] == v[2] + v[3] + v[4] for v in mr3.values()),
             "low + neutral + high = nombre d'avis")
    verifier(all(1 <= v[1] <= 5 for v in mr3.values()), "1 <= note moyenne <= 5")
    total_mr3 = sum(v[0] for v in mr3.values())
    verifier(total_mr3 == len(tokens), f"total des avis MR3 = avis silver ({len(tokens)})")

    print("\n== T07 - chargement Apache Iceberg")
    iceberg = subprocess.run(
        ["java", "-cp", JAR, "p05.LoadIceberg", "--silver", "data/silver/toy",
         "--gold", "data/gold/toy", "--warehouse", "data/warehouse/toy", "--show"],
        cwd=RACINE, capture_output=True, text=True, env=ENV)
    verifier(iceberg.returncode == 0, "chargement Iceberg sans erreur")
    verifier("9 lignes ecrites" in iceberg.stdout, "table p05.silver.reviews = 9 lignes")
    verifier("snapshots       : 1" in iceberg.stdout, "un snapshot Iceberg par table")

    print(f"\n== Bilan : {verifications - len(echecs)}/{verifications} verifications OK")
    if echecs:
        print("ECHECS :")
        for e in echecs:
            print("  -", e)
        return 1
    print("Tous les tests de reference passent.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
