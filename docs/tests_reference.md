# Tests de reference : 30 verifications sur le corpus jouet

Annexe de la slide 25 (« 30 tests sur 30 reussis »). Le fichier
[`tests/test_jobs.py`](../tests/test_jobs.py) contient le code des tests ; ce document
explique comment les lancer et donne le resultat obtenu.

## Principe

Le corpus jouet (`scripts/00_toy_corpus.py`) contient **9 avis inventes sur 3 produits
fictifs**. Ces avis ne viennent pas du jeu Amazon : ils servent a verifier, sur des cas
lisibles, que les trois jobs Java donnent les valeurs attendues.

La methode ne teste pas une copie des jobs. Elle :

1. execute les **vrais jobs** MR1, MR2 et MR3 (et le chargement Iceberg) sur `data/toy` ;
2. recalcule les resultats avec une implementation **Python independante et naive**
   (boucles et dictionnaires) ;
3. compare les deux, et compare quelques cas aux **valeurs calculees a la main**.

## Comment lancer les tests

Une commande suffit :

```bash
bash scripts/07_run_tests.sh
```

Le script construit `target/p05-jobs.jar` si besoin, genere le corpus jouet, execute les
jobs, affiche les 30 verifications et ecrit le journal complet dans
`docs/tests/resultat_tests.txt`. Le code de retour vaut 0 si tout passe.

Equivalents :

| Besoin | Commande |
|---|---|
| Execution seule (jar deja compile) | `python tests/test_jobs.py` |
| Compilation puis execution | `mvn -q -DskipTests package && python tests/test_jobs.py` |

Prerequis sur le poste : **JDK 17**, **Python 3** et **Maven** (seulement pour compiler).
Sous Windows, Hadoop exige `winutils.exe` : le test cherche `.tools/hadoop-winutils` et
l'ajoute a `HADOOP_HOME` s'il existe (voir `GUIDE.md`).

## Les 30 verifications

| Groupe | Nombre | Objet |
|---|---|---|
| T03 - MR1 | 8 | toutes les frequences produit-terme, 4 valeurs calculees a la main, somme des tf egale au nombre de tokens pour chaque produit |
| T04 - MR2 | 10 | N = 3 produits, 4 valeurs de df, 1 <= df <= N, aucun poids NaN ou infini, 2 TF-IDF calcules a la main, ordre attendu quiet > delivery |
| T06 - integration | 3 | aplatissement des trois sorties en TSV (32, 32 et 6 lignes) |
| T05 - MR3 | 6 | 3 profils mensuels calcules a la main, low + neutral + high = nombre d'avis, 1 <= note moyenne <= 5, total des avis = 9 |
| T07 - Iceberg | 3 | chargement sans erreur, table `p05.silver.reviews` = 9 lignes, un instantane par table |
| **Total** | **30** | |

### Valeurs calculees a la main

| Grandeur | Formule | Valeur attendue |
|---|---|---|
| tf(B0TOY0001, quiet) | comptage | 3 |
| tf(B0TOY0003, delivery) | comptage | 3 |
| df(quiet) | produits qui contiennent le terme | 1 |
| df(delivery) | produits qui contiennent le terme | 2 |
| tfidf(quiet, P1) | (1 + ln 3) · ln(4 / 2) | 1,454647 |
| tfidf(delivery, P3) | (1 + ln 3) · ln(4 / 3) | 0,603733 |
| B0TOY0001 · 2023-01 | 2 avis, notes 5 et 4 | (2 ; 4,5 ; 0 ; 0 ; 2) |
| B0TOY0003 · 2023-03 | 2 avis, notes 5 et 2 | (2 ; 3,5 ; 1 ; 0 ; 1) |

## Resultat du dernier passage

Passage du 9 decembre 2026, sur le jar `target/p05-jobs.jar`, JDK 17.0.18.
**30 verifications sur 30 reussies**, code de retour 0. Le journal brut est dans
[`docs/tests/resultat_tests.txt`](tests/resultat_tests.txt).

```
== Preparation du corpus jouet
== Execution de MR1, MR2, MR3 sur le corpus jouet

== T03 - MR1 : frequences
  OK   toutes les frequences sont exactes (32 paires produit-terme)
  OK   tf(B0TOY0001,quiet) = 3 (obtenu 3)
  OK   tf(B0TOY0001,delivery) = 1 (obtenu 1)
  OK   tf(B0TOY0003,delivery) = 3 (obtenu 3)
  OK   tf(B0TOY0002,battery) = 3 (obtenu 3)
  OK   somme des tf de B0TOY0001 = nombre de tokens (17)
  OK   somme des tf de B0TOY0002 = nombre de tokens (14)
  OK   somme des tf de B0TOY0003 = nombre de tokens (14)

== T04 - MR2 : DF, N et TF-IDF
  OK   N = nombre de produits distincts = 3 (obtenu 3)
  OK   df(quiet) = 1 (obtenu 1)
  OK   df(delivery) = 2 (obtenu 2)
  OK   df(battery) = 1 (obtenu 1)
  OK   df(suction) = 1 (obtenu 1)
  OK   1 <= df <= N pour toutes les lignes
  OK   aucun poids NaN ou infini
  OK   tfidf(quiet,P1) = 1.454647
  OK   tfidf(delivery,P3) = 0.603733
  OK   quiet (df=1) pese plus que delivery (df=2) pour P1

== T06 - integration : aplatissement des sorties
  OK   mr1_product_tf.tsv genere (32 lignes)
  OK   mr2_product_tfidf.tsv genere (32 lignes)
  OK   mr3_product_month.tsv genere (6 lignes)

== T05 - MR3 : profils mensuels
  OK   B0TOY0001 2023-01 = (2, 4.5, 0, 0, 2) (obtenu (2, 4.5, 0, 0, 2))
  OK   B0TOY0001 2023-03 = (1, 2.0, 1, 0, 0) (obtenu (1, 2.0, 1, 0, 0))
  OK   B0TOY0003 2023-03 = (2, 3.5, 1, 0, 1) (obtenu (2, 3.5, 1, 0, 1))
  OK   low + neutral + high = nombre d'avis
  OK   1 <= note moyenne <= 5
  OK   total des avis MR3 = avis silver (9)

== T07 - chargement Apache Iceberg
  OK   chargement Iceberg sans erreur
  OK   table p05.silver.reviews = 9 lignes
  OK   un snapshot Iceberg par table

== Bilan : 30/30 verifications OK
Tous les tests de reference passent.
```

## Ce que ces tests ne prouvent pas

Le corpus jouet est petit et sans bruit : les tests verifient le **calcul**, pas la
qualite des donnees ni la performance. Les compteurs de rejet par mapper (tous a 0 sur les
lots reels) se controlent avec `scripts/05_audit_qualite.py`.
