"""Espace Client : boutique (catalogue, panier, paiement) et historique des commandes."""

import streamlit as st

import commandes
import db
import registre
from evenements import publier

STATUTS = {"EN_ATTENTE": "🟡 En attente de paiement", "PAYEE": "🟢 Payée", "ANNULEE": "⚪ Annulée"}


def _panier() -> dict:
    return st.session_state.setdefault("panier", {})


def _ajouter(produit, user_id):
    panier = _panier()
    panier[produit["id"]] = panier.get(produit["id"], 0) + 1
    publier("add_to_cart", customer_id=user_id, product_id=produit["id"],
            category=produit["categorie"], amount=produit["prix_cents"])
    st.toast(f"{produit['nom']} ajouté au panier", icon="🛒")


def _bloc_paiement(user):
    order_id = st.session_state.get("commande_a_payer")
    if not order_id:
        return
    commande = db.lire_un("SELECT id, total_cents, statut FROM orders WHERE id = %s AND customer_id = %s",
                          (order_id, user["id"]))
    if not commande or commande["statut"] != "EN_ATTENTE":
        st.session_state.pop("commande_a_payer", None)
        return
    with st.container(border=True):
        st.subheader(f"💳 Paiement de la commande n° {order_id}")
        st.write(f"Montant à payer : **{db.mad(commande['total_cents'])}**")
        c1, c2 = st.columns(2)
        c1.text_input("Numéro de carte (simulation)", value="4242 4242 4242 4242", disabled=True)
        c2.text_input("Expiration", value="12/28", disabled=True)
        refus = st.checkbox("Simuler un refus de la banque",
                            help="Pour la démonstration : crée un paiement échoué (utile pour l'alerte AL-01).")
        b1, b2, _ = st.columns([1, 1, 2])
        if b1.button(f"Payer {db.mad(commande['total_cents'])}", type="primary", width="stretch"):
            ok, message = commandes.payer(order_id, user["id"], refus_banque=refus)
            if ok:
                st.session_state.pop("commande_a_payer", None)
                st.session_state.flash = (message, "✅")
                st.balloons()
                st.rerun()
            else:
                st.error(message)
        if b2.button("Payer plus tard", width="stretch"):
            st.session_state.pop("commande_a_payer", None)
            st.rerun()


def boutique():
    user = st.session_state.user
    if not st.session_state.get("visite_publiee"):
        publier("page_view", customer_id=user["id"])
        st.session_state.visite_publiee = True

    st.title("🛍️ Boutique")
    _bloc_paiement(user)

    produits = db.lire("SELECT id, nom, description, image_url, prix_cents, categorie "
                       "FROM products WHERE active ORDER BY categorie, prix_cents")
    categories = sorted({p["categorie"] for p in produits})

    gauche, droite = st.columns([3, 1.15], gap="large")
    with gauche:
        f1, f2 = st.columns([2, 1])
        choix = f1.pills("Catégories", categories, selection_mode="multi", label_visibility="collapsed")
        recherche = f2.text_input("Rechercher", placeholder="🔎 Rechercher un produit", label_visibility="collapsed")
        visibles = [p for p in produits
                    if (not choix or p["categorie"] in choix)
                    and (not recherche or recherche.lower() in p["nom"].lower())]
        if not visibles:
            st.info("Aucun produit ne correspond à votre recherche.")
        for i in range(0, len(visibles), 3):
            cols = st.columns(3)
            for col, p in zip(cols, visibles[i:i + 3]):
                with col.container(border=True):
                    st.markdown(f"<div class='produit-emoji'>{p['image_url'] or '📦'}</div>", unsafe_allow_html=True)
                    st.markdown(f"**{p['nom']}**")
                    st.caption(f"{p['categorie']} · {p['description'] or ''}")
                    st.markdown(f"<span class='prix'>{db.mad(p['prix_cents'])}</span>", unsafe_allow_html=True)
                    if st.button("Ajouter au panier", key=f"add-{p['id']}", icon="🛒", type="primary",
                                 width="stretch"):
                        _ajouter(p, user["id"])
                    if st.button("Voir le détail", key=f"voir-{p['id']}", type="tertiary", width="stretch"):
                        publier("product_view", customer_id=user["id"], product_id=p["id"],
                                category=p["categorie"], amount=p["prix_cents"])
                        st.session_state.produit_vu = p["id"]
                    if st.session_state.get("produit_vu") == p["id"]:
                        st.info(f"{p['description']}. Livraison en 48 h partout au Maroc.")

    with droite:
        _afficher_panier(user, {p["id"]: p for p in produits})


def _afficher_panier(user, produits):
    panier = _panier()
    with st.container(border=True):
        nb = sum(panier.values())
        st.subheader(f"🛒 Panier ({nb})")
        if not panier:
            st.caption("Votre panier est vide.")
            return
        total = 0
        for pid, q in list(panier.items()):
            p = produits.get(pid)
            if not p:
                panier.pop(pid)
                continue
            total += p["prix_cents"] * q
            st.markdown(f"{p['image_url']} **{p['nom']}**  \n{q} × {db.mad(p['prix_cents'])}")
            m, plus, suppr = st.columns(3)
            if m.button("−", key=f"moins-{pid}", width="stretch"):
                if q > 1:
                    panier[pid] = q - 1
                else:
                    panier.pop(pid)
                st.rerun()
            if plus.button("+", key=f"plus-{pid}", width="stretch"):
                panier[pid] = q + 1
                st.rerun()
            if suppr.button("🗑️", key=f"suppr-{pid}", width="stretch"):
                panier.pop(pid)
                st.rerun()
        st.divider()
        st.markdown(f"**Total : {db.mad(total)}**")
        if st.button("Commander", type="primary", icon="✅", width="stretch"):
            order_id, erreur = commandes.creer_commande(user["id"], dict(panier))
            if erreur:
                st.error(erreur)
            else:
                panier.clear()
                st.session_state.commande_a_payer = order_id
                st.rerun()


def mes_commandes():
    user = st.session_state.user
    st.title("📦 Mes commandes")
    _bloc_paiement(user)

    lignes = db.lire(
        """SELECT o.id, o.statut, o.total_cents, o.created_at,
                  string_agg(l.quantite || ' × ' || p.nom, ', ' ORDER BY p.nom) AS articles,
                  (SELECT COUNT(*) FROM payments pa WHERE pa.order_id = o.id AND pa.statut = 'ECHOUE') AS echecs
           FROM orders o
           JOIN order_lines l ON l.order_id = o.id
           JOIN products p ON p.id = l.product_id
           WHERE o.customer_id = %s
           GROUP BY o.id ORDER BY o.created_at DESC""",
        (user["id"],),
    )
    if not lignes:
        st.info("Vous n'avez pas encore passé de commande.")
        st.page_link(registre.PAGES["boutique"], label="Aller à la boutique", icon="🛍️")
        return

    payees = [l for l in lignes if l["statut"] == "PAYEE"]
    c1, c2, c3 = st.columns(3)
    c1.metric("Commandes", len(lignes), border=True)
    c2.metric("Commandes payées", len(payees), border=True)
    c3.metric("Total dépensé", db.mad(sum(l["total_cents"] for l in payees)), border=True)

    for l in lignes:
        with st.container(border=True):
            a, b, c = st.columns([3, 1.3, 1])
            a.markdown(f"**Commande n° {l['id']}** · {l['created_at']:%d/%m/%Y %H:%M}  \n{l['articles']}")
            if l["echecs"]:
                a.caption(f"{l['echecs']} tentative(s) de paiement refusée(s)")
            b.markdown(f"{STATUTS[l['statut']]}  \n**{db.mad(l['total_cents'])}**")
            if l["statut"] == "EN_ATTENTE":
                if c.button("Payer", key=f"payer-{l['id']}", type="primary", width="stretch"):
                    st.session_state.commande_a_payer = l["id"]
                    st.rerun()
                if c.button("Annuler", key=f"annuler-{l['id']}", width="stretch"):
                    commandes.annuler(l["id"], user["id"])
                    st.rerun()
