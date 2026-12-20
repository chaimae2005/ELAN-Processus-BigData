"""Espace Commercial (et Admin) : dashboard temps réel et gestion des alertes."""

from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st

import db
import registre

PERIODES = {"15 min": (15, "1 minute"), "1 h": (60, "1 minute"), "6 h": (360, "10 minutes"), "24 h": (1440, "30 minutes")}
INDIGO, ROUGE, VERT, GRIS = "#4F46E5", "#E11D48", "#059669", "#94A3B8"


# ---------------------------------------------------------------------------
# Requêtes du dashboard
# ---------------------------------------------------------------------------
def _kpis(minutes: int, decalage: int = 0):
    """Indicateurs sur [now - decalage - minutes, now - decalage[."""
    return db.lire_un(
        """WITH bornes AS (SELECT now() - make_interval(mins => %(d)s + %(m)s) AS debut,
                                  now() - make_interval(mins => %(d)s) AS fin)
           SELECT COALESCE(SUM(k.revenue_cents),0) AS ca,
                  COALESCE(SUM(k.orders_paid),0) AS payees,
                  COALESCE(SUM(k.payments_failed),0) AS echecs,
                  COALESCE(SUM(k.orders_created),0) AS commandes,
                  SUM(k.orders_paid)::float / NULLIF(SUM(k.sessions),0) AS conversion
           FROM kpi_1min k, bornes b WHERE k.category='ALL'
           AND k.window_start >= b.debut AND k.window_start < b.fin""",
        {"m": minutes, "d": decalage},
    )


def _series(minutes: int, pas: str) -> pd.DataFrame:
    lignes = db.lire(
        """WITH t AS (
             SELECT generate_series(
                      date_bin(%(pas)s::interval, now() - make_interval(mins => %(m)s), TIMESTAMPTZ '2000-01-01'),
                      date_bin(%(pas)s::interval, now(), TIMESTAMPTZ '2000-01-01'),
                      %(pas)s::interval) AS debut),
           pa AS (SELECT date_bin(%(pas)s::interval, window_start, TIMESTAMPTZ '2000-01-01') AS debut,
                         SUM(revenue_cents) AS ca, SUM(orders_paid) AS payees,
                         SUM(payments_failed) AS echecs,SUM(orders_created) AS commandes
                  FROM kpi_1min WHERE category='ALL' AND window_start >= now() - make_interval(mins => %(m)s)
                  AND window_start < now()
                  GROUP BY 1)
           SELECT t.debut, COALESCE(pa.ca, 0) / 100.0 AS ca, COALESCE(pa.payees, 0) AS payees,
                  COALESCE(pa.echecs, 0) AS echecs, COALESCE(pa.commandes, 0) AS commandes
           FROM t LEFT JOIN pa USING (debut) ORDER BY t.debut""",
        {"m": minutes, "pas": pas},
    )
    df = pd.DataFrame(lignes)
    if not df.empty:
        df["debut"] = pd.to_datetime(df["debut"], utc=True).dt.tz_convert("Africa/Casablanca")
        df["ca"] = df["ca"].astype(float)
    return df


def _par_categorie(minutes: int) -> pd.DataFrame:
    return pd.DataFrame(db.lire(
        """SELECT pr.categorie, SUM(l.quantite * l.prix_unitaire_cents) / 100.0 AS ca, SUM(l.quantite) AS articles
           FROM payments pa
           JOIN order_lines l ON l.order_id = pa.order_id
           JOIN products pr ON pr.id = l.product_id
           WHERE pa.statut = 'REUSSI' AND pa.created_at >= now() - make_interval(mins => %s)
           GROUP BY pr.categorie ORDER BY ca DESC""",
        (minutes,),
    ))


def _top_produits(minutes: int) -> pd.DataFrame:
    return pd.DataFrame(db.lire(
        """SELECT pr.nom AS produit, SUM(l.quantite) AS ventes,
                  SUM(l.quantite * l.prix_unitaire_cents) / 100.0 AS ca
           FROM payments pa
           JOIN order_lines l ON l.order_id = pa.order_id
           JOIN products pr ON pr.id = l.product_id
           WHERE pa.statut = 'REUSSI' AND pa.created_at >= now() - make_interval(mins => %s)
           GROUP BY pr.id ORDER BY ventes DESC, ca DESC LIMIT 5""",
        (minutes,),
    ))


def _dernieres_commandes() -> pd.DataFrame:
    return pd.DataFrame(db.lire(
        """SELECT o.id AS "N°", to_char(o.created_at, 'HH24:MI:SS') AS "Heure", u.nom AS "Client",
                  o.total_cents / 100.0 AS "Montant (MAD)",
                  CASE o.statut WHEN 'PAYEE' THEN '🟢 Payée' WHEN 'EN_ATTENTE' THEN '🟡 En attente'
                                ELSE '⚪ Annulée' END AS "Statut"
           FROM orders o JOIN users u ON u.id = o.customer_id
           ORDER BY o.created_at DESC LIMIT 8"""
    ))


def _delta_pct(actuel, avant):
    if not avant:
        return None
    return f"{(actuel - avant) / avant * 100:+.0f} %"


def _graphe(fig, hauteur=280):
    fig.update_layout(height=hauteur, margin=dict(l=10, r=10, t=40, b=10), legend_title_text="",
                      legend=dict(orientation="h", y=1.12, x=0), xaxis_title=None, yaxis_title=None)
    return fig


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------
def dashboard():
    from dashboard import render
    render()


# ---------------------------------------------------------------------------
# Alertes
# ---------------------------------------------------------------------------
def _valeur(code, v):
    if code == "AL-03":
        return f"× {v:.1f}"
    return f"{v:.1%}" if code in ("AL-01", "AL-04") else f"{v:.0%} de la veille"


def alertes():
    user = st.session_state.user
    t, b = st.columns([4, 1])
    t.title("🚨 Alertes commerciales")
    b.button("Actualiser", icon="🔄", width="stretch")

    def contenu():
        compte = {r["status"]: r["n"] for r in db.lire("SELECT status, COUNT(*) AS n FROM alerts GROUP BY status")}
        c = st.columns(3)
        c[0].metric("Ouvertes", compte.get("OPEN", 0), border=True)
        c[1].metric("Prises en charge", compte.get("ACK", 0), border=True)
        c[2].metric("Résolues", compte.get("RESOLVED", 0), border=True)

        filtres = {"Ouvertes": ["OPEN"], "Prises en charge": ["ACK"], "Résolues": ["RESOLVED"],
                   "Toutes": ["OPEN", "ACK", "RESOLVED"]}
        choix = st.segmented_control("Filtre", list(filtres), default="Ouvertes", key="filtre_alertes",
                                     label_visibility="collapsed")
        lignes = db.lire(
            """SELECT a.*, r.libelle, u.nom AS ack_nom FROM alerts a
               JOIN alert_rules r ON r.code = a.rule_code
               LEFT JOIN users u ON u.id = a.ack_by
               WHERE a.status = ANY(%s) ORDER BY a.created_at DESC LIMIT 50""",
            (filtres[choix or "Ouvertes"],),
        )
        if not lignes:
            st.success("Aucune alerte dans cette catégorie. ✅")
        badge = {"OPEN": ("Ouverte", "red"), "ACK": ("Prise en charge", "orange"), "RESOLVED": ("Résolue", "green")}
        for a in lignes:
            with st.container(border=True):
                g, d = st.columns([3, 1.4])
                texte, couleur = badge[a["status"]]
                g.markdown(f"**{a['rule_code']} · {a['libelle']}** :{couleur}-badge[{texte}]")
                g.write(f"Valeur observée : **{_valeur(a['rule_code'], a['observed_value'])}** "
                        f"(seuil : {_valeur(a['rule_code'], a['threshold'])})")
                infos = f"Déclenchée le {a['created_at']:%d/%m/%Y à %H:%M:%S}"
                if a["ack_nom"]:
                    infos += f" · prise en charge par {a['ack_nom']}"
                if a["resolution_note"]:
                    infos += f" · note : {a['resolution_note']}"
                g.caption(infos)
                if a["status"] == "OPEN" and d.button("Prendre en charge", key=f"ack-{a['id']}", width="stretch"):
                    db.ecrire("UPDATE alerts SET status = 'ACK', ack_by = %s, ack_at = now() "
                              "WHERE id = %s AND status = 'OPEN'", (user["id"], a["id"]))
                    db.journaliser(user["id"], "ALERTE_ACK", str(a["id"]))
                    st.rerun()
                if a["status"] in ("OPEN", "ACK"):
                    with d.popover("Résoudre", width="stretch"):
                        note = st.text_input("Note de résolution", key=f"note-{a['id']}")
                        if st.button("Confirmer", key=f"res-{a['id']}", type="primary"):
                            db.ecrire("UPDATE alerts SET status = 'RESOLVED', resolved_at = now(), "
                                      "resolution_note = %s, ack_by = COALESCE(ack_by, %s), "
                                      "ack_at = COALESCE(ack_at, now()) WHERE id = %s",
                                      (note or None, user["id"], a["id"]))
                            db.journaliser(user["id"], "ALERTE_RESOLUE", str(a["id"]))
                            st.rerun()
        st.caption("Les alertes sont déclenchées automatiquement par le moteur d'alertes (AL-01 à AL-04).")

    contenu()
