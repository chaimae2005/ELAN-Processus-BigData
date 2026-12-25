"""Éléments visuels communs : couleurs, en-têtes de page, graphiques et formats."""
import streamlit as st

MAJORELLE, SAFRAN, CIEL, GRENADE, MENTHE = "#4B3FD1", "#D07F00", "#2B8FC4", "#C2324B", "#12876A"
ENCRE, DOUX, TRAIT = "#1B1D2E", "#5C6078", "#DDDFEC"

CSS = """<style>
.stApp, .stApp [data-testid="stHeader"] {background: #F6F7FB;}
.stApp [data-testid="stMainBlockContainer"] {padding-left: clamp(1rem, 3vw, 3.5rem); padding-right: clamp(1rem, 3vw, 3.5rem);}
.stApp [class*="st-key-carte"] h3 {padding-top: .15rem;}
[data-testid="stSidebarNavSectionHeader"] {color: #9C9AD0; font-weight: 500;}
[data-testid="stSidebarNavLink"][aria-current="page"] {background: #4B3FD1;}
[data-testid="stSidebarNavLink"][aria-current="page"] * {color: #FFFFFF;}
.stApp [class*="st-key-carte"], .stApp [data-testid="stMetric"] {background: #FFFFFF;}
.st-key-carte_ca [data-testid="stMetric"] {padding: 0;}
.st-key-carte_ca [data-testid="stMetricValue"] {font-size: 2.9rem; letter-spacing: -.03em; line-height: 1.1;}
.stApp [data-testid="stMetricValue"], .stApp [data-testid="stMetricDelta"] {font-variant-numeric: tabular-nums;}
.st-key-bandeau_alerte {background: #FBEAEE; border-radius: 8px; padding: .55rem 1rem;}
.st-key-bandeau_alerte p {color: #8E1F34;}
.st-key-marque {background: #17163D; border-radius: 14px; padding: 2.6rem 2.4rem;}
.st-key-marque h1, .st-key-marque p {color: #FFFFFF;}
.st-key-marque [data-testid="stCaptionContainer"] {opacity: 1;}
.st-key-marque [data-testid="stCaptionContainer"] p {color: #C9C7F0;}
</style>"""


def entete(titre: str, sous_titre: str):
    """Titre de page. Renvoie la zone de droite, pour les filtres et les actions."""
    with st.container(horizontal=True, vertical_alignment="bottom", horizontal_alignment="distribute"):
        with st.container(gap="xxsmall", width="content"):
            st.title(titre, anchor=False)
            st.caption(sous_titre)
        return st.container(horizontal=True, vertical_alignment="center", horizontal_alignment="right",
                            width="content")


def carte(cle: str, titre: str | None = None, aide: str | None = None, **options):
    """Bloc blanc à bordure fine, avec un titre et une ligne d'explication."""
    bloc = st.container(border=True, key=f"carte_{cle}", **options)
    if titre:
        with bloc.container(gap="xxsmall"):
            st.subheader(titre, anchor=False)
            if aide:
                st.caption(aide)
    return bloc


def nombre(valeur, decimales: int = 0) -> str:
    """1234567.8 → « 1 234 568 » (espaces insécables)."""
    return f"{float(valeur or 0):,.{decimales}f}".replace(",", "\u202f").replace(".", ",")


def court(valeur) -> str:
    """Étiquette de graphique : 1009732 → « 1 010 k »."""
    v = float(valeur or 0)
    return f"{nombre(v / 1000)}\u202fk" if abs(v) >= 100_000 else nombre(v)


def pourcent(valeur, decimales: int = 1) -> str:
    return "—" if valeur is None else f"{float(valeur) * 100:.{decimales}f}".replace(".", ",") + "\u202f%"


def mad(titre: str):
    """Colonne de montant : séparateur de milliers du navigateur, unité dans le titre."""
    return st.column_config.NumberColumn(f"{titre} (MAD)", format="localized", step=1)


AXE = {"axisLine": {"show": False}, "axisTick": {"show": False}, "axisLabel": {"color": DOUX}}


def courbe(frame, x, y, nom, format_valeur="%,.0f MAD"):
    """Évolution d'une seule mesure dans le temps."""
    return {
        "tooltip": {"trigger": "axis", "valueFormatter": format_valeur},
        "dataset": {"source": frame}, "color": [MAJORELLE],
        "grid": {"left": 4, "right": 34, "top": 16, "bottom": 4, "containLabel": True},
        "xAxis": {"type": "category", "boundaryGap": False, **AXE},
        "yAxis": {"type": "value", "splitNumber": 4, "splitLine": {"lineStyle": {"color": TRAIT}}, **AXE,
                  "axisLabel": {"color": DOUX, "formatter": "compact"}},
        "series": [{"name": nom, "type": "line", "encode": {"x": x, "y": y}, "showSymbol": len(frame) < 3,
                    "symbolSize": 8, "lineStyle": {"width": 2}, "areaStyle": {"opacity": 0.10}}],
    }


def colonnes_empilees(frame, x, series, format_valeur="%,d"):
    """Colonnes empilées ; series = [(colonne, nom, couleur)]."""
    return {
        "tooltip": {"trigger": "axis", "valueFormatter": format_valeur},
        "legend": {"top": 0, "left": 0, "icon": "roundRect", "itemWidth": 10, "itemHeight": 10},
        "dataset": {"source": frame}, "color": [c for _, _, c in series],
        "grid": {"left": 4, "right": 4, "top": 36, "bottom": 4, "containLabel": True},
        "xAxis": {"type": "category", **AXE},
        "yAxis": {"type": "value", "splitNumber": 4, "minInterval": 1,
                  "splitLine": {"lineStyle": {"color": TRAIT}}, **AXE},
        "series": [{"name": nom, "type": "bar", "stack": "total", "barMaxWidth": 22,
                    "encode": {"x": x, "y": col}, "itemStyle": {"borderColor": "#FFFFFF", "borderWidth": 1}}
                   for col, nom, _ in series],
    }


def barres(noms, valeurs, etiquettes, couleurs=MAJORELLE):
    """Barres horizontales, de la plus grande (en haut) à la plus petite, valeur écrite au bout."""
    couleurs = [couleurs] * len(noms) if isinstance(couleurs, str) else couleurs
    return {
        "grid": {"left": 4, "right": 96, "top": 4, "bottom": 4, "containLabel": True},
        "xAxis": {"type": "value", "show": False, "min": 0},
        "yAxis": {"type": "category", "inverse": True, "data": list(noms), **AXE,
                  "axisLabel": {"color": ENCRE, "fontSize": 13}},
        "series": [{"type": "bar", "barMaxWidth": 20, "label": {"show": True, "position": "right",
                                                                "color": ENCRE, "formatter": "{b|}"},
                    "data": [{"value": float(v), "itemStyle": {"color": c, "borderRadius": [0, 4, 4, 0]},
                              "label": {"formatter": e}} for v, e, c in zip(valeurs, etiquettes, couleurs)]}],
    }
