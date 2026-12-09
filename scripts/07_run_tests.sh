#!/usr/bin/env bash
# 07 - Lance les 30 tests de reference de la slide 25 sur le corpus jouet.
#
# Prerequis sur le poste : JDK 17, Python 3 et, pour construire le jar, Maven.
# Le script :
#   1. construit target/p05-jobs.jar s'il est absent ;
#   2. genere le corpus jouet (9 avis, 3 produits) et les fichiers silver ;
#   3. execute les vrais jobs MR1, MR2, MR3 puis le chargement Apache Iceberg ;
#   4. compare les sorties a une implementation Python naive et aux valeurs
#      calculees a la main ;
#   5. ecrit le journal complet dans docs/tests/resultat_tests.txt.
#
# Usage : bash scripts/07_run_tests.sh
# Code de retour : 0 si les 30 verifications passent, 1 sinon.

set -u

RACINE="$(cd "$(dirname "$0")/.." && pwd)"
cd "$RACINE" || exit 1

JAR="target/p05-jobs.jar"
JOURNAL="docs/tests/resultat_tests.txt"
mkdir -p docs/tests

if [ ! -f "$JAR" ]; then
    if command -v mvn >/dev/null 2>&1; then
        echo "[07] Jar absent : mvn -q -DskipTests package"
        mvn -q -DskipTests package || exit 1
    else
        echo "[07] Jar absent et Maven introuvable : lancer 'mvn package' d'abord." >&2
        exit 1
    fi
fi

PYTHON="${PYTHON:-python3}"
command -v "$PYTHON" >/dev/null 2>&1 || PYTHON=python
command -v "$PYTHON" >/dev/null 2>&1 || PYTHON=py
if ! command -v "$PYTHON" >/dev/null 2>&1; then
    echo "[07] Python 3 introuvable." >&2
    exit 1
fi

{
    echo "# Tests de reference - corpus jouet (slide 25)"
    echo "# Date : $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "# Commande : bash scripts/07_run_tests.sh"
    echo "# Java : $(java -version 2>&1 | head -1)"
    echo
} >"$JOURNAL"

set -o pipefail
"$PYTHON" tests/test_jobs.py 2>&1 | tee -a "$JOURNAL"
STATUT=${PIPESTATUS[0]}

if [ "$STATUT" -eq 0 ]; then
    echo "[07] Journal ecrit dans $JOURNAL"
else
    echo "[07] Echec (code $STATUT) ; journal dans $JOURNAL" >&2
fi
exit "$STATUT"
