"""Administration : comptes, produits, seuils d'alerte, supervision."""

import os

import pandas as pd
import streamlit as st

import auth
import db
import ui

ROLES = {"CLIENT": "Client", "COMMERCIAL": "Commercial", "ADMIN": "Administrateur"}


# ---------------------------------------------------------------------------
# Comptes
# ---------------------------------------------------------------------------
def comptes():
    moi = st.session_state.user
    droite = ui.entete("Comptes", "Qui peut entrer dans cet espace, et avec quels droits.")
    with droite:
        avec_demo = st.toggle("Afficher les clients de démonstration", value=False)
    users = pd.DataFrame(db.lire(
        "SELECT id, nom, email, role, active, created_at FROM users "
        + ("" if avec_demo else "WHERE email NOT LIKE 'client.demo%%@elan.ma' "
                                "AND email NOT LIKE 'bigdata.demo%%@elan.invalid' ") + "ORDER BY id"))
    with st.grid(3, min_column_width=180):
        for role, nom in {"ADMIN": "Administrateurs", "COMMERCIAL": "Commerciaux", "CLIENT": "Clients"}.items():
            st.metric(nom, int((users["role"] == role).sum()) if not users.empty else 0, border=True)
    st.dataframe(users.assign(role=users["role"].map(lambda r: [ROLES[r]])), hide_index=True, column_config={
        "id": "N°", "nom": "Nom", "email": "E-mail",
        "role": st.column_config.MultiselectColumn("Rôle", options=list(ROLES.values()), color=["gray", "blue", "violet"]),
        "active": st.column_config.CheckboxColumn("Actif"),
        "created_at": st.column_config.DatetimeColumn("Créé le", format="DD/MM/YYYY HH:mm")})

    gauche, droite = st.columns(2, gap="small")
    with gauche, ui.carte("nouveau", "Créer un compte interne", height="stretch"), \
            st.form("nouveau_compte", clear_on_submit=True, border=False):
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
                db.journaliser(moi["id"], "COMPTE_CREE", f"compte {user['id']} ({role})")
                st.success(f"Compte {ROLES[role]} créé pour {user['email']}.")

    with droite, ui.carte("modifier", "Modifier un compte", height="stretch"):
        if users.empty:
            return
        choix = st.selectbox("Compte", users["id"].tolist(),
                             format_func=lambda i: f"{users.set_index('id').loc[i, 'nom']}, "
                                                   f"{users.set_index('id').loc[i, 'email']}")
        cible = users.set_index("id").loc[choix]
        soi_meme = int(choix) == moi["id"]
        with st.form("modifier_compte", border=False):
            nouveau_role = st.selectbox("Rôle", list(ROLES), index=list(ROLES).index(cible["role"]),
                                        format_func=lambda value: ROLES[value], disabled=soi_meme)
            actif = st.toggle("Compte actif", value=bool(cible["active"]), disabled=soi_meme)
            if soi_meme:
                st.caption("Vous ne pouvez pas modifier votre propre rôle ni désactiver votre compte.")
            if st.form_submit_button("Enregistrer le compte", type="primary", disabled=soi_meme):
                db.ecrire("UPDATE users SET role = %s, active = %s WHERE id = %s", (nouveau_role, actif, int(choix)))
                db.journaliser(moi["id"], "COMPTE_MODIFIE", f"compte {int(choix)} → {nouveau_role}, actif={actif}")
                st.rerun()


# ---------------------------------------------------------------------------
# Catalogue
# ---------------------------------------------------------------------------
def catalogue():
    moi = st.session_state.user
    ui.entete("Produits", "Modifiez le tableau, puis enregistrez. La boutique est mise à jour aussitôt.")
    produits = pd.DataFrame(db.lire(
        "SELECT id, CASE WHEN image_url LIKE 'https://images.unsplash.com/%%' THEN image_url || '?w=160&h=200&fit=crop&q=60' ELSE image_url END AS photo, nom, categorie, prix_cents / 100.0 AS prix, active FROM products ORDER BY id"))
    produits["prix"] = produits["prix"].astype(float)
    edite = st.data_editor(produits, hide_index=True, disabled=["id", "photo"], key="editeur_produits", column_config={
        "id": "N°", "photo": st.column_config.ImageColumn("Photo", width="small"), "nom": "Nom",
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

    with ui.carte("ajout", "Ajouter un produit"), st.form("nouveau_produit", clear_on_submit=True, border=False):
        a, b, c, d = st.columns([1.6, 1.1, 0.9, 1.4])
        nom = a.text_input("Nom")
        categorie = b.selectbox("Catégorie", sorted(set(produits["categorie"])) or ["Divers"], accept_new_options=True)
        prix = c.number_input("Prix (MAD)", min_value=1.0, value=199.0, step=10.0)
        icone = d.text_input("Lien de la photo", placeholder="https://…")
        description = st.text_input("Description")
        if st.form_submit_button("Ajouter le produit", type="primary"):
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
    ui.entete("Seuils d'alerte", "À partir de quand une variation devient une alerte.")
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
@st.cache_resource
def _client_kafka():
    from confluent_kafka.admin import AdminClient
    return AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})


def _etat_kafka():
    if not os.environ.get("KAFKA_BOOTSTRAP"):
        return None
    try:
        topics = _client_kafka().list_topics(timeout=2).topics
        return sorted(t for t in topics if not t.startswith("__"))
    except Exception:
        return None


def pipeline():
    import bigdata_db as bd
    ui.entete("Supervision", "État des composants en direct et journal des actions.")

    @st.fragment(run_every=5)
    def indicateurs():
        topics = _etat_kafka()
        recus = db.lire_un(
            """SELECT COUNT(*) FILTER (WHERE updated_at >= now() - interval '5 minutes') AS recents,
                      MAX(updated_at) AS dernier, EXTRACT(EPOCH FROM now()-MAX(updated_at)) AS age
               FROM kpi_1min WHERE category='ALL'""")
        age = None if recus["age"] is None else float(recus["age"])
        depuis = "—" if age is None else f"{age:.0f} s" if age < 120 else f"{age / 60:.0f} min" if age < 7200 else f"{age / 3600:.0f} h"
        with st.grid(4, min_column_width=150):
            st.metric("Kafka", "En ligne" if topics else "Hors ligne", border=True,
                      help=", ".join(topics) if topics else "Le service kafka n'est pas lancé ou pas joignable.")
            st.metric("Minutes publiées en 5 min", recus["recents"], border=True)
            st.metric("Dernier calcul il y a", depuis, border=True,
                      help="Sans nouvelle visite sur la boutique, aucun calcul n'est nécessaire.")
            st.metric("Dernière publication", "—" if not recus["dernier"] else f"{recus['dernier']:%H:%M:%S}", border=True)
    indicateurs()

    minutes, flux, audit = st.tabs(["Dernières minutes calculées", "Flux et composants", "Journal d'audit"])
    with minutes:
        evts = pd.DataFrame(db.lire(
            """SELECT window_start, revenue_cents/100.0 AS ca, orders_created, orders_paid, payments_failed, updated_at
               FROM kpi_1min WHERE category='ALL' ORDER BY window_start DESC LIMIT 30"""))
        if evts.empty:
            st.info("Rien à afficher. Lancez LANCER.bat, puis passez une commande dans la boutique.")
        else:
            st.dataframe(evts.assign(ca=evts["ca"].astype(float).round()), hide_index=True, column_config={
                "window_start": st.column_config.DatetimeColumn("Minute", format="DD/MM HH:mm"),
                "ca": ui.mad("Encaissé"), "orders_created": "Commandes",
                "orders_paid": "Payées", "payments_failed": "Refusées",
                "updated_at": st.column_config.DatetimeColumn("Publiée à", format="HH:mm:ss")})
    with flux:
        runtime = bd.table("SELECT query_name,active AND updated_at > now()-interval '2 minutes' AS actif,last_batch_id,"
                           "updated_at FROM serving.pipeline_runtime ORDER BY query_name")
        if runtime:
            st.dataframe(pd.DataFrame(runtime), hide_index=True, column_config={
                "query_name": "Flux Spark", "actif": st.column_config.CheckboxColumn("Actif"), "last_batch_id": "Dernier lot",
                "updated_at": st.column_config.DatetimeColumn("Signe de vie", format="DD/MM HH:mm:ss")})
        else:
            st.info("Spark n'a pas encore démarré.")
        statut = db.lire("SELECT component,last_event_time,last_batch_at FROM pipeline_status ORDER BY component")
        if statut:
            st.dataframe(pd.DataFrame(statut), hide_index=True, column_config={
                "component": "Composant",
                "last_event_time": st.column_config.DatetimeColumn("Dernier événement", format="DD/MM HH:mm:ss"),
                "last_batch_at": st.column_config.DatetimeColumn("Dernier lot", format="DD/MM HH:mm:ss")})
    with audit:
        st.dataframe(pd.DataFrame(db.lire(
            """SELECT a.created_at, COALESCE(u.email, '—') AS compte, a.action, COALESCE(a.target, '') AS cible
               FROM audit_log a LEFT JOIN users u ON u.id = a.user_id ORDER BY a.id DESC LIMIT 50""")), hide_index=True,
            column_config={"created_at": st.column_config.DatetimeColumn("Date", format="DD/MM/YYYY HH:mm:ss"),
                           "compte": "Compte", "action": "Action", "cible": "Détail"})
