"""Espace Administrateur : comptes, catalogue, seuils d'alerte, pipeline."""

import pandas as pd
import streamlit as st

import auth
import db
from evenements import _producteur

ROLES = {"CLIENT": "Client", "COMMERCIAL": "Commercial", "ADMIN": "Administrateur"}


# ---------------------------------------------------------------------------
# Comptes
# ---------------------------------------------------------------------------
def comptes():
    moi = st.session_state.user
    st.title("👥 Comptes utilisateurs")

    avec_demo = st.toggle("Afficher les clients de démonstration", value=False)
    users = pd.DataFrame(db.lire(
        "SELECT id, nom, email, role, active, created_at FROM users "
        + ("" if avec_demo else "WHERE email NOT LIKE 'client.demo%%@elan.ma' ") + "ORDER BY id"))
    c = st.columns(3)
    for col, role in zip(c, ["CLIENT", "COMMERCIAL", "ADMIN"]):
        col.metric({"CLIENT": "Clients", "COMMERCIAL": "Commerciaux", "ADMIN": "Administrateurs"}[role], int((users["role"] == role).sum()) if not users.empty else 0, border=True)
    st.dataframe(users, hide_index=True, column_config={
        "id": "ID", "nom": "Nom", "email": "E-mail",
        "role": st.column_config.TextColumn("Rôle"), "active": st.column_config.CheckboxColumn("Actif"),
        "created_at": st.column_config.DatetimeColumn("Créé le", format="DD/MM/YYYY HH:mm")})

    gauche, droite = st.columns(2, gap="large")
    with gauche, st.form("nouveau_compte", clear_on_submit=True):
        st.subheader("Créer un compte interne")
        nom = st.text_input("Nom")
        email = st.text_input("E-mail")
        mdp = st.text_input("Mot de passe provisoire", type="password")
        role = st.selectbox("Rôle", ["COMMERCIAL", "ADMIN"], format_func=lambda value: ROLES[value])
        if st.form_submit_button("Créer le compte", type="primary"):
            user, erreur = auth.inscrire(nom, email, mdp, mdp)
            if erreur:
                st.error(erreur)
            else:
                db.ecrire("UPDATE users SET role = %s WHERE id = %s", (role, user["id"]))
                db.journaliser(moi["id"], "COMPTE_CREE", f"{user['email']} ({role})")
                st.success(f"Compte {ROLES[role]} créé pour {user['email']}.")

    with droite:
        st.subheader("Modifier un compte")
        if users.empty:
            return
        choix = st.selectbox("Compte", users["id"].tolist(),
                             format_func=lambda i: f"{users.set_index('id').loc[i, 'nom']} · "
                                                   f"{users.set_index('id').loc[i, 'email']}")
        cible = users.set_index("id").loc[choix]
        soi_meme = int(choix) == moi["id"]
        with st.form("modifier_compte"):
            nouveau_role = st.selectbox("Rôle", list(ROLES), index=list(ROLES).index(cible["role"]),
                                        format_func=lambda value: ROLES[value], disabled=soi_meme)
            actif = st.toggle("Compte actif", value=bool(cible["active"]), disabled=soi_meme)
            if soi_meme:
                st.caption("Vous ne pouvez pas modifier votre propre rôle ni désactiver votre compte.")
            if st.form_submit_button("Enregistrer", type="primary", disabled=soi_meme):
                db.ecrire("UPDATE users SET role = %s, active = %s WHERE id = %s", (nouveau_role, actif, int(choix)))
                db.journaliser(moi["id"], "COMPTE_MODIFIE", f"{cible['email']} → {nouveau_role}, actif={actif}")
                st.rerun()


# ---------------------------------------------------------------------------
# Catalogue
# ---------------------------------------------------------------------------
def catalogue():
    moi = st.session_state.user
    st.title("🗂️ Catalogue produits")
    produits = pd.DataFrame(db.lire(
        "SELECT id, CASE WHEN image_url LIKE 'https://images.unsplash.com/%%' THEN image_url || '?w=160&h=200&fit=crop&q=60' ELSE image_url END AS photo, nom, categorie, prix_cents / 100.0 AS prix, active FROM products ORDER BY id"))
    produits["prix"] = produits["prix"].astype(float)
    st.caption("Modifiez directement le tableau puis cliquez sur « Enregistrer les modifications ».")
    edite = st.data_editor(produits, hide_index=True, disabled=["id", "photo"], key="editeur_produits", column_config={
        "id": "ID", "photo": st.column_config.ImageColumn("Photo", width="small"), "nom": "Nom",
        "categorie": "Catégorie", "prix": st.column_config.NumberColumn("Prix (MAD)", min_value=0.01, format="%.2f"),
        "active": st.column_config.CheckboxColumn("En vente")})
    if st.button("Enregistrer les modifications", type="primary"):
        n = 0
        for (_, avant), (_, apres) in zip(produits.iterrows(), edite.iterrows()):
            if not avant.equals(apres):
                db.ecrire("UPDATE products SET nom=%s, categorie=%s, prix_cents=%s, active=%s WHERE id=%s",
                          (apres["nom"], apres["categorie"], round(apres["prix"] * 100),
                           bool(apres["active"]), int(apres["id"])))
                n += 1
        db.journaliser(moi["id"], "CATALOGUE_MODIFIE", f"{n} produit(s)")
        st.success(f"{n} produit(s) mis à jour.")

    with st.form("nouveau_produit", clear_on_submit=True):
        st.subheader("Ajouter un produit")
        a, b, c, d = st.columns([1.6, 1.1, 0.9, 1.4])
        nom = a.text_input("Nom")
        categorie = b.selectbox("Catégorie", sorted(set(produits["categorie"])) or ["Divers"], accept_new_options=True)
        prix = c.number_input("Prix (MAD)", min_value=1.0, value=199.0, step=10.0)
        icone = d.text_input("Lien de la photo", placeholder="https://…")
        description = st.text_input("Description")
        if st.form_submit_button("Ajouter", type="primary"):
            if len(nom.strip()) < 2:
                st.error("Indiquez un nom de produit.")
            else:
                db.ecrire("INSERT INTO products (nom, description, image_url, prix_cents, categorie) "
                          "VALUES (%s,%s,%s,%s,%s)", (nom.strip(), description, icone, round(prix * 100), categorie))
                db.journaliser(moi["id"], "PRODUIT_AJOUTE", nom)
                st.success(f"« {nom} » ajouté au catalogue.")
                st.rerun()


# ---------------------------------------------------------------------------
# Seuils d'alerte
# ---------------------------------------------------------------------------
def seuils():
    moi = st.session_state.user
    st.title("🎚️ Seuils d'alerte")
    st.caption("AL-01 et AL-04 : seuil en proportion (0,20 = 20 %). AL-02 : part du CA de la veille (0,60 = 60 %). "
               "AL-03 : multiple de la moyenne (3 = trois fois).")
    regles = pd.DataFrame(db.lire("SELECT * FROM alert_rules ORDER BY code"))
    edite = st.data_editor(regles, hide_index=True, disabled=["code", "libelle"], column_config={
        "code": "Code", "libelle": "Règle",
        "threshold": st.column_config.NumberColumn("Seuil", min_value=0.0, format="%.3f"),
        "window_minutes": st.column_config.NumberColumn("Fenêtre (min)", min_value=1, step=1),
        "min_volume": st.column_config.NumberColumn("Volume minimal", min_value=0, step=1),
        "cooldown_minutes": st.column_config.NumberColumn("Anti-spam (min)", min_value=0, step=1),
        "active": st.column_config.CheckboxColumn("Active")})
    if st.button("Enregistrer les seuils", type="primary"):
        for _, r in edite.iterrows():
            db.ecrire("UPDATE alert_rules SET threshold=%s, window_minutes=%s, min_volume=%s, cooldown_minutes=%s, "
                      "active=%s WHERE code=%s",
                      (float(r["threshold"]), int(r["window_minutes"]), int(r["min_volume"]),
                       int(r["cooldown_minutes"]), bool(r["active"]), r["code"]))
        db.journaliser(moi["id"], "SEUILS_MODIFIES")
        st.success("Seuils enregistrés.")


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------
def _etat_kafka():
    producteur = _producteur()
    if producteur is None:
        return None
    try:
        topics = producteur.list_topics(timeout=2).topics
        return sorted(t for t in topics if not t.startswith("__"))
    except Exception:
        return None


def pipeline():
    import bigdata_db as bd
    st.title("🛰️ Supervision du pipeline")

    @st.fragment(run_every=5)
    def contenu():
        topics = _etat_kafka()
        recus = db.lire_un(
            """SELECT COUNT(*) FILTER (WHERE updated_at >= now() - interval '5 minutes') AS recents,
                      COUNT(*) AS total, MAX(updated_at) AS dernier,
                      EXTRACT(EPOCH FROM now()-MAX(updated_at)) AS latence
               FROM kpi_1min WHERE category='ALL'""")
        c = st.columns(4)
        c[0].metric("Kafka", "🟢 En ligne" if topics else "🔴 Hors ligne", border=True,
                    help=", ".join(topics) if topics else "Le service kafka n'est pas lancé ou pas joignable.")
        c[1].metric("Minutes Gold publiées (5 min)", recus["recents"], border=True)
        c[2].metric("Depuis le dernier lot", 
                    "—" if recus["latence"] is None else f"{float(recus['latence']):.1f} s", border=True,
                    help="Temps écoulé depuis la dernière publication Gold. Un flux sans nouvel achat peut rester inactif.")
        c[3].metric("Dernière publication", "—" if not recus["dernier"] else f"{recus['dernier']:%H:%M:%S}", border=True)
        if topics:
            st.caption("Topics : " + " · ".join(topics))

        st.subheader("Dernières minutes calculées par Spark")
        evts = pd.DataFrame(db.lire(
            """SELECT window_start AS "Minute",revenue_cents/100.0 AS "CA (MAD)",
                      orders_created AS "Commandes",orders_paid AS "Payées",payments_failed AS "Échecs",
                      updated_at AS "Publication" FROM kpi_1min WHERE category='ALL'
                      ORDER BY window_start DESC LIMIT 15"""))
        if evts.empty:
            st.info("Aucun KPI publié pour le moment. Lancez LANCER.bat puis passez une commande dans la boutique.")
        else:
            st.dataframe(evts, hide_index=True)
        runtime = bd.table("SELECT query_name AS flux,active,last_batch_id AS lot,updated_at AS heartbeat "
                           "FROM serving.pipeline_runtime ORDER BY query_name")
        if runtime:
            st.subheader("Flux du médaillon")
            st.dataframe(pd.DataFrame(runtime), hide_index=True)

        statut = db.lire("SELECT * FROM pipeline_status ORDER BY component")
        if statut:
            st.subheader("État des composants")
            st.dataframe(pd.DataFrame(statut), hide_index=True)

        st.subheader("Journal d'audit")
        st.dataframe(pd.DataFrame(db.lire(
            """SELECT to_char(a.created_at, 'DD/MM HH24:MI:SS') AS "Date", COALESCE(u.email, '—') AS "Compte",
                      a.action AS "Action", COALESCE(a.target, '') AS "Cible"
               FROM audit_log a LEFT JOIN users u ON u.id = a.user_id ORDER BY a.id DESC LIMIT 15""")), hide_index=True)

    contenu()
