"""P05 - Restitution : termes caracteristiques et tendances mensuelles.

Tableau de bord bilingue (francais par defaut, anglais en option).
Le tableau de bord lit UNIQUEMENT les tables Apache Iceberg produites par le
pipeline (MapReduce -> TSV -> Iceberg), via DuckDB et l'extension `iceberg`.
Aucune valeur n'est codee en dur.

Lancement local   : streamlit run dashboard/app.py
Lancement Docker  : docker compose up -d dashboard  (port 8501)
"""

from __future__ import annotations

import os

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOTS = ["dev", "validation"]
SEUIL_AVIS = 20  # seuil pedagogique du cahier des charges (configurable)

# Palette sobre : un bleu institutionnel, un accent terre cuite, des gris.
BLEU = "#1F4E79"
BLEU_CLAIR = "#5B7FA6"
ACCENT = "#B45309"
GRIS_CLAIR = "#CBD5E1"
NOTES = {"basses": "#9F1239", "neutres": "#B45309", "hautes": "#166534"}

# ---------------------------------------------------------------------------
# Traductions : toutes les chaines affichees passent par TEXTES
# ---------------------------------------------------------------------------
TEXTES = {
    "fr": {
        "langue": "Langue",
        "titre_app": "Analyse des avis clients",
        "sous_titre_app": "MapReduce et Apache Iceberg",
        "lot": "Lot de données",
        "lot_aide": "dev = petit lot de démonstration, validation = lot élargi (cf. rapport, F10)",
        "masquer": "Masquer les produits de moins de {n} avis",
        "seuil": "Seuil de support (nombre d'avis)",
        "produit": "Produit analysé",
        "refs": "Ignorer les références (termes contenant des chiffres)",
        "resume": "{produits} produits et {avis} avis dans le lot « {lot} ».",
        "erreur": "Aucun produit ne dépasse le seuil. Lancer d'abord le pipeline : "
                  "`docker compose run --rm pipeline`",
        "entete": "Avis clients Amazon — analyse distribuée",
        "entete_sous": "Catégorie Appliances · source Amazon Reviews 2023 · lot « {lot} » · "
                       "les termes affichés sont des termes caractéristiques, "
                       "pas un indicateur de sentiment.",
        "m_avis": "Avis analysés",
        "m_produits": "Produits",
        "m_termes": "Termes indexés",
        "m_note": "Note moyenne",
        "m_periode": "Période couverte",
        "m_periode_aide": "du {debut} au {fin}",
        "onglets": ["Vue d'ensemble", "Termes du produit", "Tendance mensuelle",
                    "Requêtes SQL", "Catalogue Iceberg"],
        "g_produits": "Produits les plus commentés (nombre d'avis)",
        "g_distrib": "Distribution des notes, toutes périodes",
        "c_basses": "Notes basses (1-2)",
        "c_neutres": "Notes neutres (3)",
        "c_hautes": "Notes hautes (4-5)",
        "g_mois": "Note moyenne par mois (mois comptant au moins 20 avis, tous produits)",
        "axe_avis": "avis",
        "axe_mois": "mois",
        "axe_note": "note moyenne / 5",
        "section_produit": "Produit sélectionné",
        "p_avis": "Avis du produit",
        "p_note": "Note moyenne",
        "p_termes": "Termes distinctifs",
        "avert_faible": "Effectif faible : {n} avis (seuil {seuil}). "
                        "Les termes et la tendance sont peu fiables (T08).",
        "g_top15": "Top 15 des termes par TF-IDF",
        "detail_scores": "Détail des scores",
        "col_terme": "terme",
        "col_tf": "TF (occurrences)",
        "col_df": "DF (produits)",
        "cap_tfidf": "Un TF-IDF élevé signifie que le terme est fréquent chez ce produit et "
                     "rare chez les autres. Cela n'établit ni une opinion positive, "
                     "ni une relation causale.",
        "titre_tendance": "Évolution mensuelle — {produit}",
        "avert_total": "Seulement {n} avis au total : la courbe ne peut pas être interprétée "
                       "comme une tendance solide.",
        "info_mois": "{n} mois comptent moins de 5 avis (points peu fiables) : {liste}",
        "g_volume": "Volume d'avis et note moyenne par mois",
        "axe_nb_avis": "nombre d'avis",
        "legende_note": "Note moyenne",
        "detail_mensuel": "Détail mensuel",
        "col_mois": "mois",
        "col_avis": "avis",
        "col_note": "note moyenne",
        "col_low": "notes 1-2",
        "col_neutral": "notes 3",
        "col_high": "notes 4-5",
        "cap_mois": "Les mois sans avis sont absents de la table : ce ne sont pas des notes "
                    "nulles. Une évolution constatée ne démontre pas de cause commerciale.",
        "titre_sql": "Requêtes SQL exécutées sur les tables Iceberg",
        "cap_sql": "Les mêmes requêtes figurent dans `scripts/04_sql_queries.py` "
                   "(moteur DuckDB, extension iceberg).",
        "q1": "Q1 - Top 10 des termes TF-IDF du produit sélectionné",
        "q2": "Q2 - Produits comptant au moins 20 avis",
        "q3": "Q3 - Tendance mensuelle du produit sélectionné",
        "titre_cat": "Catalogue Iceberg (métadonnées et instantanés)",
        "col_table": "table",
        "col_lignes": "lignes",
        "col_snap": "instantanés",
        "col_empl": "emplacement",
        "fichiers": "Fichiers de la table gold.product_terms",
        "col_fichier": "fichier",
        "col_octets": "octets",
        "dossier": "Dossier de la table : `{chemin}`",
        "pied": "P05 - Mastère 1 IA et Data Science · pipeline MapReduce (Hadoop 3.4.1) "
                "et tables Apache Iceberg, restitué par DuckDB et Streamlit.",
    },
    "en": {
        "langue": "Language",
        "titre_app": "Customer review analysis",
        "sous_titre_app": "MapReduce and Apache Iceberg",
        "lot": "Data batch",
        "lot_aide": "dev = small demonstration batch, validation = larger batch (see report, F10)",
        "masquer": "Hide products with fewer than {n} reviews",
        "seuil": "Support threshold (number of reviews)",
        "produit": "Selected product",
        "refs": "Ignore references (terms containing digits)",
        "resume": "{produits} products and {avis} reviews in the “{lot}” batch.",
        "erreur": "No product reaches the threshold. Run the pipeline first: "
                  "`docker compose run --rm pipeline`",
        "entete": "Amazon customer reviews — distributed analysis",
        "entete_sous": "Appliances category · source Amazon Reviews 2023 · batch “{lot}” · "
                       "the listed terms are characteristic terms, not a sentiment measure.",
        "m_avis": "Reviews analysed",
        "m_produits": "Products",
        "m_termes": "Indexed terms",
        "m_note": "Average rating",
        "m_periode": "Covered period",
        "m_periode_aide": "from {debut} to {fin}",
        "onglets": ["Overview", "Product terms", "Monthly trend",
                    "SQL queries", "Iceberg catalogue"],
        "g_produits": "Most reviewed products (number of reviews)",
        "g_distrib": "Rating distribution, all periods",
        "c_basses": "Low ratings (1-2)",
        "c_neutres": "Neutral ratings (3)",
        "c_hautes": "High ratings (4-5)",
        "g_mois": "Average rating per month (months with at least 20 reviews, all products)",
        "axe_avis": "reviews",
        "axe_mois": "month",
        "axe_note": "average rating / 5",
        "section_produit": "Selected product",
        "p_avis": "Product reviews",
        "p_note": "Average rating",
        "p_termes": "Distinctive terms",
        "avert_faible": "Small sample: {n} reviews (threshold {seuil}). "
                        "Terms and trend are unreliable (T08).",
        "g_top15": "Top 15 terms by TF-IDF",
        "detail_scores": "Score details",
        "col_terme": "term",
        "col_tf": "TF (occurrences)",
        "col_df": "DF (products)",
        "cap_tfidf": "A high TF-IDF means the term is frequent for this product and rare for "
                     "the others. It establishes neither a positive opinion nor a causal link.",
        "titre_tendance": "Monthly evolution — {produit}",
        "avert_total": "Only {n} reviews in total: the curve cannot be read as a solid trend.",
        "info_mois": "{n} months have fewer than 5 reviews (unreliable points): {liste}",
        "g_volume": "Review volume and average rating per month",
        "axe_nb_avis": "number of reviews",
        "legende_note": "Average rating",
        "detail_mensuel": "Monthly details",
        "col_mois": "month",
        "col_avis": "reviews",
        "col_note": "average rating",
        "col_low": "ratings 1-2",
        "col_neutral": "ratings 3",
        "col_high": "ratings 4-5",
        "cap_mois": "Months without reviews are missing from the table: they are not zero "
                    "ratings. An observed evolution does not prove any commercial cause.",
        "titre_sql": "SQL queries executed on the Iceberg tables",
        "cap_sql": "The same queries are in `scripts/04_sql_queries.py` "
                   "(DuckDB engine, iceberg extension).",
        "q1": "Q1 - Top 10 TF-IDF terms of the selected product",
        "q2": "Q2 - Products with at least 20 reviews",
        "q3": "Q3 - Monthly trend of the selected product",
        "titre_cat": "Iceberg catalogue (metadata and snapshots)",
        "col_table": "table",
        "col_lignes": "rows",
        "col_snap": "snapshots",
        "col_empl": "location",
        "fichiers": "Files of the gold.product_terms table",
        "col_fichier": "file",
        "col_octets": "bytes",
        "dossier": "Table folder: `{chemin}`",
        "pied": "P05 - Master's year 1 in AI and Data Science · MapReduce pipeline "
                "(Hadoop 3.4.1) and Apache Iceberg tables, served by DuckDB and Streamlit.",
    },
}

st.set_page_config(
    page_title="P05 - Lakehouse",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ---------------------------------------------------------------------------
# Feuille de style : typographie, cartes d'indicateurs, tableaux
# ---------------------------------------------------------------------------
st.markdown(
    """
    <style>
      .block-container {padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1300px;}
      html, body, [class*="css"] {font-family: "Segoe UI", "Inter", system-ui, sans-serif;}
      h1 {font-size: 1.65rem; font-weight: 600; letter-spacing: -0.01em; color: #0F172A;}
      h2 {font-size: 1.15rem; font-weight: 600; color: #0F172A;}
      h3 {font-size: 1rem;    font-weight: 600; color: #0F172A;}
      [data-testid="stMetric"] {
        background: #F8FAFC; border: 1px solid #E2E8F0; border-radius: 6px;
        padding: 0.8rem 1rem;
      }
      [data-testid="stMetricLabel"] p {
        font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.06em;
        color: #64748B; font-weight: 600;
      }
      [data-testid="stMetricValue"] {font-size: 1.45rem; font-weight: 600; color: #0F172A;}
      .entete {
        border-bottom: 2px solid #1F4E79; padding-bottom: 0.7rem; margin-bottom: 1.1rem;
      }
      .entete .titre {font-size: 1.5rem; font-weight: 600; color: #0F172A; margin: 0;}
      .entete .sous-titre {font-size: 0.86rem; color: #64748B; margin-top: 0.25rem;}
      .section {font-size: 0.72rem; font-weight: 700; letter-spacing: 0.08em;
                text-transform: uppercase; color: #1F4E79; margin: 1.2rem 0 0.4rem 0;}
      div[data-testid="stSidebarNav"] {display: none;}
      section[data-testid="stSidebar"] {border-right: 1px solid #E2E8F0;}
      .stTabs [data-baseweb="tab"] {font-size: 0.9rem; padding: 0.55rem 0.9rem;}
      footer {visibility: hidden;}
    </style>
    """,
    unsafe_allow_html=True,
)


def entrepot(lot: str) -> str:
    return os.path.join(RACINE, "data", "warehouse", lot, "p05").replace("\\", "/")


@st.cache_resource
def connexion() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    try:
        con.execute("INSTALL iceberg")
        con.execute("LOAD iceberg")
    except Exception:  # extension indisponible : on lit les Parquet
        pass
    return con


def requete(sql: str, params: list | None = None) -> pd.DataFrame:
    return connexion().execute(sql, params or []).df()


@st.cache_data(ttl=30, show_spinner=False)
def table(lot: str, nom: str) -> pd.DataFrame:
    """Lit une table Iceberg : iceberg_scan, sinon les fichiers Parquet."""
    chemin = f"{entrepot(lot)}/{nom}"
    try:
        return requete(f"SELECT * FROM iceberg_scan('{chemin}')")
    except Exception:
        return requete(f"SELECT * FROM read_parquet('{chemin}/data/*.parquet')")


def mise_en_forme(fig, hauteur: int = 340, legende: bool = False):
    """Style commun des graphiques : sobre, sans grille verticale."""
    fig.update_layout(
        template="plotly_white",
        height=hauteur,
        margin=dict(l=8, r=8, t=46, b=8),
        font=dict(family="Segoe UI, Inter, sans-serif", size=12, color="#334155"),
        title=dict(font=dict(size=13, color="#0F172A")),
        showlegend=legende,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, font=dict(size=11)),
        hoverlabel=dict(font=dict(family="Segoe UI, sans-serif")),
    )
    fig.update_xaxes(showgrid=False, linecolor="#E2E8F0")
    fig.update_yaxes(gridcolor="#EEF2F6", zeroline=False)
    return fig


# ---------------------------------------------------------------------------
# Barre laterale : langue puis filtres
# ---------------------------------------------------------------------------
noms_langues = {"Français": "fr", "English": "en"}
choix_langue = st.sidebar.radio("Langue / Language", list(noms_langues), index=0,
                                horizontal=True)
langue = noms_langues[choix_langue]
t = TEXTES[langue]


def nombre(valeur: int) -> str:
    """Separateur de milliers : espace insecable en francais, virgule en anglais."""
    return f"{valeur:,}".replace(",", "\u00a0" if langue == "fr" else ",")


st.sidebar.markdown(
    f"<div style='font-size:1.05rem;font-weight:600;color:#0F172A;'>{t['titre_app']}</div>"
    f"<div style='font-size:0.8rem;color:#64748B;margin-bottom:0.9rem;'>"
    f"{t['sous_titre_app']}</div>",
    unsafe_allow_html=True,
)
lot = st.sidebar.radio(t["lot"], LOTS, index=0, help=t["lot_aide"])
st.sidebar.divider()

avis = table(lot, "silver/reviews")
termes = table(lot, "gold/product_terms")
mois = table(lot, "gold/product_month_metrics")

note_produit = (mois.assign(somme=mois["avg_rating"] * mois["reviews"])
                .groupby("parent_asin", as_index=False)
                .agg(somme=("somme", "sum"), n=("reviews", "sum")))
note_produit["note_moyenne"] = (note_produit["somme"] / note_produit["n"]).round(3)
support = (mois.groupby("parent_asin", as_index=False)
           .agg(n_avis=("reviews", "sum"))
           .merge(note_produit[["parent_asin", "note_moyenne"]], on="parent_asin", how="left"))

masquer = st.sidebar.checkbox(t["masquer"].format(n=SEUIL_AVIS), value=True)
seuil = st.sidebar.slider(t["seuil"], 1, 200, SEUIL_AVIS)

produits = support.sort_values("n_avis", ascending=False)
if masquer:
    produits = produits[produits["n_avis"] >= seuil]
if produits.empty:
    st.error(t["erreur"])
    st.stop()

libelles = {f"{r.parent_asin} ({nombre(int(r.n_avis))} {t['axe_avis']})": r.parent_asin
            for r in produits.itertuples()}
choix = st.sidebar.selectbox(t["produit"], list(libelles.keys()))
produit = libelles[choix]
ignorer_chiffres = st.sidebar.checkbox(t["refs"], value=True)
st.sidebar.divider()
st.sidebar.caption(t["resume"].format(produits=nombre(len(support)),
                                      avis=nombre(int(support["n_avis"].sum())),
                                      lot=lot))

# ---------------------------------------------------------------------------
# En-tete et indicateurs
# ---------------------------------------------------------------------------
st.markdown(
    f"""
    <div class="entete">
      <p class="titre">{t['entete']}</p>
      <div class="sous-titre">{t['entete_sous'].format(lot=lot)}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric(t["m_avis"], nombre(len(avis)))
k2.metric(t["m_produits"], nombre(support["parent_asin"].nunique()))
k3.metric(t["m_termes"], nombre(len(termes)))
k4.metric(t["m_note"], f"{avis['rating'].mean():.2f} / 5")
k5.metric(t["m_periode"], f"{mois['month'].min()[:4]} - {mois['month'].max()[:4]}",
          help=t["m_periode_aide"].format(debut=mois["month"].min(), fin=mois["month"].max()))

onglets = st.tabs(t["onglets"])

# ---------------------------------------------------------------------------
with onglets[0]:
    c1, c2 = st.columns(2)
    with c1:
        top = support.sort_values("n_avis", ascending=False).head(15).sort_values("n_avis")
        fig = px.bar(top, x="n_avis", y="parent_asin", orientation="h",
                     title=t["g_produits"],
                     labels={"n_avis": t["axe_avis"], "parent_asin": ""},
                     color_discrete_sequence=[BLEU])
        fig.update_traces(text=top["n_avis"], textposition="outside", cliponaxis=False)
        fig.update_xaxes(range=[0, top["n_avis"].max() * 1.16])
        st.plotly_chart(mise_en_forme(fig, 420), width="stretch")
    with c2:
        part = pd.DataFrame({
            "classe": [t["c_basses"], t["c_neutres"], t["c_hautes"]],
            "avis": [int(mois["low"].sum()), int(mois["neutral"].sum()), int(mois["high"].sum())],
        })
        fig = px.bar(part, x="classe", y="avis", text="avis", title=t["g_distrib"],
                     labels={"classe": "", "avis": t["axe_avis"]}, color="classe",
                     color_discrete_sequence=[NOTES["basses"], NOTES["neutres"], NOTES["hautes"]])
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig = mise_en_forme(fig, 420)
        fig.update_layout(showlegend=False)
        fig.update_yaxes(range=[0, part["avis"].max() * 1.12])
        st.plotly_chart(fig, width="stretch")

    # On ne garde que les mois avec assez d'avis : sinon la courbe est du bruit.
    somme = (mois.assign(s=mois["avg_rating"] * mois["reviews"])
             .groupby("month", as_index=False).agg(s=("s", "sum"), n=("reviews", "sum")))
    somme["note_moyenne"] = (somme["s"] / somme["n"]).round(3)
    somme = somme[somme["n"] >= 20]
    fig = px.line(somme, x="month", y="note_moyenne", markers=True, title=t["g_mois"],
                  labels={"month": t["axe_mois"], "note_moyenne": t["axe_note"]},
                  color_discrete_sequence=[BLEU])
    fig.update_yaxes(range=[1, 5])
    st.plotly_chart(mise_en_forme(fig, 300), width="stretch")

# ---------------------------------------------------------------------------
with onglets[1]:
    infos = support[support["parent_asin"] == produit].iloc[0]
    st.markdown(f"<div class='section'>{t['section_produit']}</div>", unsafe_allow_html=True)
    st.subheader(f"`{produit}`")
    c1, c2, c3 = st.columns(3)
    c1.metric(t["p_avis"], int(infos["n_avis"]))
    c2.metric(t["p_note"], f"{infos['note_moyenne']:.2f} / 5")
    c3.metric(t["p_termes"], len(termes[termes["parent_asin"] == produit]))

    if infos["n_avis"] < SEUIL_AVIS:
        st.warning(t["avert_faible"].format(n=int(infos["n_avis"]), seuil=SEUIL_AVIS))

    terme = termes[termes["parent_asin"] == produit].copy()
    if ignorer_chiffres:
        terme = terme[~terme["term"].str.contains(r"\d")]
    terme = terme.sort_values(["tfidf", "term"], ascending=[False, True]).head(15)

    c1, c2 = st.columns([3, 2])
    with c1:
        fig = px.bar(terme.sort_values("tfidf"), x="tfidf", y="term", orientation="h",
                     title=t["g_top15"],
                     labels={"tfidf": "TF-IDF", "term": ""},
                     text=terme.sort_values("tfidf")["tfidf"].round(2),
                     color_discrete_sequence=[BLEU_CLAIR])
        fig.update_traces(textposition="outside", cliponaxis=False)
        st.plotly_chart(mise_en_forme(fig, 440), width="stretch")
    with c2:
        st.markdown(f"<div class='section'>{t['detail_scores']}</div>", unsafe_allow_html=True)
        st.dataframe(terme[["term", "tf_raw", "df", "n_products", "tfidf"]]
                     .rename(columns={"term": t["col_terme"], "tf_raw": t["col_tf"],
                                      "df": t["col_df"], "n_products": "N",
                                      "tfidf": "TF-IDF"}),
                     width="stretch", hide_index=True, height=420)

    st.caption(t["cap_tfidf"])

# ---------------------------------------------------------------------------
with onglets[2]:
    m = mois[mois["parent_asin"] == produit].sort_values("month")
    st.markdown(f"<div class='section'>{t['section_produit']}</div>", unsafe_allow_html=True)
    st.subheader(t["titre_tendance"].format(produit=f"`{produit}`"))
    if m["reviews"].sum() < SEUIL_AVIS:
        st.warning(t["avert_total"].format(n=int(m["reviews"].sum())))
    faible = m[m["reviews"] < 5]
    if len(faible):
        st.info(t["info_mois"].format(n=len(faible),
                                      liste=", ".join(faible["month"].tolist()[:8])))

    fig = px.bar(m, x="month", y="reviews", title=t["g_volume"],
                 labels={"month": t["axe_mois"], "reviews": t["axe_nb_avis"]},
                 color_discrete_sequence=[GRIS_CLAIR])
    fig.add_scatter(x=m["month"], y=m["avg_rating"], mode="lines+markers",
                    name=t["legende_note"], yaxis="y2",
                    line=dict(color=ACCENT, width=2), marker=dict(size=5))
    fig = mise_en_forme(fig, 380, legende=True)
    fig.update_layout(
        legend=dict(orientation="h", yanchor="top", y=-0.18, x=0),
        yaxis2=dict(overlaying="y", side="right", range=[1, 5], dtick=1,
                    title=t["axe_note"], showgrid=False),
    )
    st.plotly_chart(fig, width="stretch")

    st.markdown(f"<div class='section'>{t['detail_mensuel']}</div>", unsafe_allow_html=True)
    st.dataframe(m.drop(columns=["parent_asin"]).rename(
                     columns={"month": t["col_mois"], "reviews": t["col_avis"],
                              "avg_rating": t["col_note"], "low": t["col_low"],
                              "neutral": t["col_neutral"], "high": t["col_high"]}),
                 width="stretch", hide_index=True)
    st.caption(t["cap_mois"])

# ---------------------------------------------------------------------------
with onglets[3]:
    st.subheader(t["titre_sql"])
    st.caption(t["cap_sql"])

    q1 = f"""SELECT term, tf_raw, df, ROUND(tfidf, 4) AS tfidf
FROM iceberg_scan('{entrepot(lot)}/gold/product_terms')
WHERE parent_asin = '{produit}'
ORDER BY tfidf DESC, term ASC
LIMIT 10"""
    q2 = f"""SELECT parent_asin,
       SUM(reviews) AS avis,
       ROUND(SUM(avg_rating * reviews) / SUM(reviews), 3) AS note_moyenne,
       ROUND(1.0 * SUM(low) / SUM(reviews), 3) AS part_notes_basses
FROM iceberg_scan('{entrepot(lot)}/gold/product_month_metrics')
GROUP BY parent_asin
HAVING SUM(reviews) >= 20
ORDER BY avis DESC
LIMIT 10"""
    q3 = f"""SELECT month, reviews, ROUND(avg_rating, 2) AS note_moyenne,
       ROUND(avg_rating - LAG(avg_rating) OVER (ORDER BY month), 3) AS variation
FROM iceberg_scan('{entrepot(lot)}/gold/product_month_metrics')
WHERE parent_asin = '{produit}'
ORDER BY month"""

    for titre, sql in [(t["q1"], q1), (t["q2"], q2), (t["q3"], q3)]:
        with st.expander(titre, expanded=titre.startswith("Q1")):
            st.code(sql, language="sql")
            st.dataframe(requete(sql), width="stretch", hide_index=True)

# ---------------------------------------------------------------------------
with onglets[4]:
    st.subheader(t["titre_cat"])
    lignes = []
    for nom, chemin in [("silver.reviews", "silver/reviews"),
                        ("gold.product_terms", "gold/product_terms"),
                        ("gold.product_month_metrics", "gold/product_month_metrics")]:
        dossier = f"{entrepot(lot)}/{chemin}"
        nb = len(table(lot, chemin))
        try:
            nb_snap = len(requete(f"SELECT * FROM iceberg_snapshots('{dossier}')"))
        except Exception:
            nb_snap = "n/d"
        lignes.append({t["col_table"]: nom, t["col_lignes"]: nb,
                       t["col_snap"]: nb_snap, t["col_empl"]: dossier})
    st.dataframe(pd.DataFrame(lignes), width="stretch", hide_index=True)

    st.markdown(f"<div class='section'>{t['fichiers']}</div>", unsafe_allow_html=True)
    fichiers = []
    for racine, _dirs, noms in os.walk(os.path.join(RACINE, "data", "warehouse", lot)):
        for n in noms:
            complet = os.path.join(racine, n)
            if "product_terms" in complet.replace("\\", "/"):
                fichiers.append({t["col_fichier"]:
                                 os.path.relpath(complet, RACINE).replace("\\", "/"),
                                 t["col_octets"]: os.path.getsize(complet)})
    st.dataframe(pd.DataFrame(fichiers), width="stretch", hide_index=True)
    st.caption(t["dossier"].format(chemin=f"{entrepot(lot)}/gold/product_terms"))

st.divider()
st.caption(t["pied"])
