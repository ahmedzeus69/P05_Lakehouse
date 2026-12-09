# Flux MapReduce des trois jobs

Chaque job lit un fichier texte place dans HDFS et ecrit un repertoire de sortie neuf,
identifie par un run id (`/p05/gold/<lot>/<run_id>/<sortie>`).

## MR1 - frequences lexicales par produit

Entree : `tokens.tsv` (review_key, parent_asin, tokens).

```mermaid
flowchart LR
    A["tokens.tsv<br/>review_key, parent_asin, tokens"] --> B["Mapper<br/>decoupe la ligne"]
    B --> C["cle = parent_asin + tab + terme<br/>valeur = 1"]
    C --> D["Combiner<br/>somme locale"]
    D --> E["Shuffle / Sort<br/>regroupe par (produit, terme)"]
    E --> F["Reducer<br/>somme globale = tf_raw"]
    F --> G["part-r-00000<br/>parent_asin, terme, tf_raw"]
```

## MR2 - TF-IDF par produit

Entree : la sortie de MR1. MR2 demarre seulement si MR1 a reussi.

```mermaid
flowchart LR
    A["mr1_product_tf<br/>parent_asin, terme, tf_raw"] --> B["Mapper<br/>cle = terme"]
    B --> C["valeur = parent_asin + tab + tf_raw"]
    C --> D["Shuffle / Sort<br/>regroupe par terme"]
    D --> E["Reducer<br/>df = produits distincts<br/>tfidf = (1 + ln tf) x ln((N+1)/(df+1))"]
    E --> F["part-r-00000<br/>parent_asin, terme, tf_raw, df, N, tfidf"]
```

Pas de Combiner : le calcul de `df` exige la liste complete des produits d'un terme. Une
somme locale ne donnerait pas un nombre de produits distincts, elle fausserait le resultat.

## MR3 - tendances mensuelles

Entree : `reviews.tsv` (review_key, parent_asin, month, rating, n_tokens). MR3 ne depend pas
de MR1 : il tourne en parallele de MR1.

```mermaid
flowchart LR
    A["reviews.tsv<br/>review_key, parent_asin, month, rating"] --> B["Mapper<br/>cle = parent_asin + tab + mois"]
    B --> C["valeur = 1, note, low, neutral, high"]
    C --> D["Combiner<br/>somme composante par composante"]
    D --> E["Shuffle / Sort<br/>regroupe par (produit, mois)"]
    E --> F["Reducer<br/>avis, note moyenne, low, neutral, high"]
    F --> G["part-r-00000<br/>parent_asin, mois, avis, moyenne, low, neutral, high"]
```

## Justification du Combiner

| Job | Combiner | Raison |
|---|---|---|
| MR1 | oui | l'agregation est une somme de 1 : associative et commutative, elle peut donc etre faite partiellement sur le noeud qui emet, ce qui reduit le volume envoye dans le shuffle |
| MR2 | non | `df` est un nombre de produits **distincts** ; fusionner deux listes locales de produits n'est pas une somme, un Combiner changerait le resultat |
| MR3 | oui | les cinq composantes (avis, somme des notes, low, neutral, high) s'additionnent independamment ; la moyenne finale reste exacte car elle est calculee dans le Reducer a partir des sommes |

## Decision sur le Partitioner

Le Partitioner par defaut (`HashPartitioner` sur la cle) est conserve pour les trois jobs, sans
partitioner personnalise : la cle de chaque job est deja la cle de regroupement
(`(produit, terme)` pour MR1, `terme` pour MR2, `(produit, mois)` pour MR3), donc le hachage
envoie une meme cle vers un seul Reducer. C'est exactement ce qu'exige l'agregation ; un
partitioner par produit apporterait seulement un tri de sortie par produit, sans changer les
resultats, et n'a pas d'interet avec un seul Reducer.

## Regles communes

- sortie vers un repertoire neuf : si le repertoire existe, le job refuse de demarrer
  (`Sortie deja presente ... utiliser un nouveau run id`) ;
- ligne d'entree invalide : compteur `LIGNE_INVALIDE` incremente et affiche a la fin du job,
  la ligne n'est pas traitee silencieusement ;
- MR2 verifie `1 <= df <= N` et refuse tout poids non fini (compteurs `DF_HORS_BORNES`,
  `POIDS_NON_FINI`) ;
- MR3 verifie `low + neutral + high = avis` et `1 <= moyenne <= 5` (compteur
  `INCOHERENCE_CLASSES`).
