/* Élan — boutique ÉLAN Big Data (site d'une seule page, sans framework) */
"use strict";

// Reprise des préférences du navigateur dans l'espace de noms ÉLAN.
for (const [stockage, suffixes] of [
  [localStorage, ["panier", "favoris", "newsletter", "adresse"]],
  [sessionStorage, ["suite", "derniere", "visite"]],
]) {
  try {
    for (const suffixe of suffixes) {
      const cle = `elan_${suffixe}`;
      const source = Object.keys(stockage).find(k => k !== cle && k.endsWith(`_${suffixe}`));
      if (source && stockage.getItem(cle) === null) {
        stockage.setItem(cle, stockage.getItem(source));
      }
    }
  } catch { /* Stockage indisponible en navigation privée. */ }
}


// ---------------------------------------------------------------------------
// État
// ---------------------------------------------------------------------------
const etat = {
  produits: [],
  user: null,
  panier: lireStockage("elan_panier", {}),     // { idProduit: quantite }
  favoris: lireStockage("elan_favoris", []),   // [idProduit]
  commandeEnAttente: null,                       // commande créée mais pas encore payée
};

const UNSPLASH = "https://images.unsplash.com/photo-";
const VISUELS = {
  heros: UNSPLASH + "1441984904996-e0b6ba687e04",
  editorial: UNSPLASH + "1552196563-55cd4e45efb3",
  auth: UNSPLASH + "1555529771-835f59fc5efe",
  categories: {
    "Mode": UNSPLASH + "1441986300917-64674bd600d8",
    "Électronique": UNSPLASH + "1505740420928-5e560c06d30e",
    "Maison": UNSPLASH + "1553114552-c4ece3a33c93",
    "Beauté": UNSPLASH + "1608571423902-eed4a5ad8108",
    "Sport": UNSPLASH + "1646239646963-b0b9be56d6b5",
  },
};
const ORDRE_CATEGORIES = ["Mode", "Électronique", "Maison", "Beauté", "Sport"];
const VILLES = ["Casablanca", "Rabat", "Marrakech", "Fès", "Tanger", "Agadir", "Meknès", "Oujda", "Kénitra", "Tétouan", "El Jadida", "Autre ville"];

const $ = (sel, racine = document) => racine.querySelector(sel);
const $$ = (sel, racine = document) => [...racine.querySelectorAll(sel)];
const page = $("#page");

function lireStockage(cle, defaut) {
  try { return JSON.parse(localStorage.getItem(cle)) ?? defaut; } catch { return defaut; }
}
function ecrireStockage(cle, valeur) {
  try { localStorage.setItem(cle, JSON.stringify(valeur)); } catch { /* navigation privée */ }
}
function esc(texte) {
  return String(texte ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
const formatMad = new Intl.NumberFormat("fr-FR", { style: "currency", currency: "MAD" });
const mad = cents => formatMad.format((cents || 0) / 100);
const produit = id => etat.produits.find(p => p.id === Number(id));
const categoriesTriees = () => {
  const presentes = [...new Set(etat.produits.map(p => p.categorie))];
  return presentes.sort((a, b) => (ORDRE_CATEGORIES.indexOf(a) + 1 || 99) - (ORDRE_CATEGORIES.indexOf(b) + 1 || 99));
};

// ---------------------------------------------------------------------------
// Icônes (traits fins)
// ---------------------------------------------------------------------------
const svg = (d, t = 20, extra = "") => `<svg viewBox="0 0 24 24" width="${t}" height="${t}" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" ${extra}>${d}</svg>`;
const ICONES = {
  coeur: t => svg('<path d="M19.5 5.6a4.9 4.9 0 0 0-7 0l-.5.6-.5-.6a4.9 4.9 0 0 0-7 7l.6.6L12 20l6.9-6.8.6-.6a4.9 4.9 0 0 0 0-7z"/>', t),
  fleche: t => svg('<path d="M5 12h14M13 6l6 6-6 6"/>', t, 'class="fleche"'),
  camion: t => svg('<path d="M3 6h11v10H3zM14 9h4l3 3v4h-7"/><circle cx="7" cy="17.5" r="1.8"/><circle cx="17" cy="17.5" r="1.8"/>', t),
  retour: t => svg('<path d="M9 14 4 9l5-5"/><path d="M4 9h11a5 5 0 0 1 0 10h-3"/>', t),
  cadenas: t => svg('<rect x="4.5" y="10.5" width="15" height="10" rx="2"/><path d="M8 10.5V7.5a4 4 0 0 1 8 0v3"/>', t),
  bulle: t => svg('<path d="M20 15a2 2 0 0 1-2 2H8l-4 4V5a2 2 0 0 1 2-2h12a2 2 0 0 1 2 2z"/>', t),
  sac: t => svg('<path d="M5 8h14l-1.2 12H6.2z"/><path d="M9 8V6.5a3 3 0 0 1 6 0V8"/>', t),
  croix: t => svg('<path d="M6 6l12 12M18 6 6 18"/>', t),
  loupe: t => svg('<circle cx="11" cy="11" r="7.5"/><path d="m20.5 20.5-4-4"/>', t),
  boite: t => svg('<path d="M3.5 7.5 12 3l8.5 4.5v9L12 21l-8.5-4.5z"/><path d="M3.5 7.5 12 12l8.5-4.5M12 12v9"/>', t),
};

// ---------------------------------------------------------------------------
// Photos
// ---------------------------------------------------------------------------
function urlPhoto(url, largeur) {
  if (!url || !/^https?:\/\//.test(url)) return null;
  if (url.includes("images.unsplash.com")) return `${url}${url.includes("?") ? "&" : "?"}auto=format&fit=crop&w=${largeur}&q=80`;
  return url;
}
function photo(url, alt, largeur = 900, classe = "") {
  const src = urlPhoto(url, largeur);
  const initiales = esc(String(alt || "").split(/\s+/).slice(0, 2).map(m => m[0] || "").join("").toUpperCase());
  return `<div class="photo ${classe}"><span class="initiales">${initiales}</span>${src ? `<img src="${src}" alt="${esc(alt)}" loading="lazy" decoding="async" onload="this.classList.add('chargee')" onerror="this.remove()">` : ""}</div>`;
}

// ---------------------------------------------------------------------------
// Appels à l'API
// ---------------------------------------------------------------------------
async function api(chemin, options = {}) {
  const reponse = await fetch(chemin, {
    method: options.method || "GET",
    headers: options.body ? { "Content-Type": "application/json" } : {},
    body: options.body ? JSON.stringify(options.body) : undefined,
    credentials: "same-origin",
  });
  let donnees = null;
  try { donnees = await reponse.json(); } catch { /* réponse vide */ }
  if (!reponse.ok) {
    const message = typeof donnees?.detail === "string" ? donnees.detail : "Une erreur est survenue. Réessayez.";
    const erreur = new Error(message);
    erreur.statut = reponse.status;
    throw erreur;
  }
  return donnees;
}
function suivre(type, product_id = null, quantite = 1) {
  api("/api/evenement", { method: "POST", body: { type, product_id, quantite } }).catch(() => {});
}

// ---------------------------------------------------------------------------
// Composants
// ---------------------------------------------------------------------------
function topVentes() {
  return [...etat.produits].filter(p => p.ventes > 0).sort((a, b) => b.ventes - a.ventes).slice(0, 4).map(p => p.id);
}

function carteProduit(p) {
  const top = topVentes().includes(p.id);
  const fav = etat.favoris.includes(p.id);
  return `
    <article class="carte-produit revele" data-voir="${p.id}">
      <div style="position:relative">
        ${photo(p.image, p.nom, 700)}
        <div class="badges">${top ? '<span class="badge badge-noir">Best-seller</span>' : ""}${p.nouveau && !top ? '<span class="badge">Nouveau</span>' : ""}</div>
        <button class="coeur ${fav ? "actif" : ""}" data-fav="${p.id}" aria-label="${fav ? "Retirer des favoris" : "Ajouter aux favoris"}">${ICONES.coeur(17)}</button>
        <button class="ajout-rapide" data-ajout="${p.id}">Ajouter au panier</button>
      </div>
      <div class="carte-infos">
        <div><h3>${esc(p.nom)}</h3><small>${esc(p.categorie)}</small></div>
        <span class="prix">${mad(p.prix_cents)}</span>
      </div>
    </article>`;
}
const grille = produits => `<div class="grille">${produits.map(carteProduit).join("")}</div>`;

function toast(message, type = "") {
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.innerHTML = message;
  $("#toasts").appendChild(el);
  setTimeout(() => { el.classList.add("sortie"); setTimeout(() => el.remove(), 300); }, 2800);
}

function modale({ titre, texte = "", contenu = "", boutons = [] }) {
  return new Promise(resolve => {
    const fond = document.createElement("div");
    fond.className = "modale-fond";
    fond.innerHTML = `
      <div class="modale" role="dialog" aria-modal="true">
        <h3>${titre}</h3>${texte ? `<p>${texte}</p>` : ""}${contenu}
        <div class="actions">${boutons.map((b, i) => `<button class="btn btn-petit ${b.classe || "btn-contour"}" data-i="${i}">${b.texte}</button>`).join("")}</div>
      </div>`;
    const fermer = valeur => { fond.remove(); resolve(valeur); };
    fond.addEventListener("click", e => {
      if (e.target === fond) return fermer(null);
      const b = e.target.closest("[data-i]");
      if (b) fermer(boutons[b.dataset.i].valeur(fond));
    });
    document.body.appendChild(fond);
  });
}

function boutonChargement(bouton, actif, texte) {
  if (actif) {
    bouton.dataset.texte = bouton.innerHTML;
    bouton.innerHTML = `<span class="spin"></span>${texte || "Patientez…"}`;
    bouton.disabled = true;
  } else {
    bouton.innerHTML = bouton.dataset.texte || bouton.innerHTML;
    bouton.disabled = false;
  }
}

function etatVide({ icone = "boite", titre, texte, bouton = "Découvrir la boutique", lien = "#/boutique" }) {
  return `<div class="vide"><div class="cercle">${ICONES[icone](24)}</div><h3>${titre}</h3><p>${texte}</p>
    ${bouton ? `<button class="btn btn-noir" data-aller="${lien}">${bouton}</button>` : ""}</div>`;
}

function reveler() {
  const observateur = new IntersectionObserver(entrees => {
    entrees.forEach(e => { if (e.isIntersecting) { e.target.classList.add("visible"); observateur.unobserve(e.target); } });
  }, { rootMargin: "0px 0px -40px 0px" });
  $$(".revele").forEach((el, i) => { el.style.transitionDelay = `${(i % 4) * 70}ms`; observateur.observe(el); });
}

// ---------------------------------------------------------------------------
// Panier et favoris
// ---------------------------------------------------------------------------
const nbArticles = () => Object.values(etat.panier).reduce((a, b) => a + b, 0);
const lignesPanier = () => Object.entries(etat.panier).map(([id, q]) => ({ p: produit(id), q })).filter(l => l.p);
const totalPanier = () => lignesPanier().reduce((s, l) => s + l.p.prix_cents * l.q, 0);

function sauverPanier() {
  for (const id of Object.keys(etat.panier)) if (etat.produits.length && !produit(id)) delete etat.panier[id];
  ecrireStockage("elan_panier", etat.panier);
  etat.commandeEnAttente = null; // le panier a changé : il faudra une nouvelle commande
  majCompteurs();
  if ($("#tiroir-panier").classList.contains("ouvert")) dessinerPanier();
}

function ajouterAuPanier(id, quantite = 1, { silencieux = false } = {}) {
  const p = produit(id);
  if (!p) return;
  const avant = etat.panier[p.id] || 0;
  etat.panier[p.id] = Math.min(avant + quantite, 20);
  const ajoutes = etat.panier[p.id] - avant;
  sauverPanier();
  if (ajoutes > 0) suivre("add_to_cart", p.id, ajoutes);
  const pastille = $("#nb-panier");
  pastille.classList.remove("rebond"); void pastille.offsetWidth; pastille.classList.add("rebond");
  if (!silencieux) toast(`${esc(p.nom)} ajouté au panier <u data-ouvrir-panier>Voir le panier</u>`);
}

function changerQuantite(id, delta) {
  const avant = etat.panier[id] || 0;
  const q = Math.max(0, Math.min(avant + delta, 20));
  if (q === 0) delete etat.panier[id];
  else etat.panier[id] = q;
  sauverPanier();
  if (q > avant) suivre("add_to_cart", Number(id), q - avant);
  if (q < avant) suivre("remove_from_cart", Number(id), avant - q);
}

function basculerFavori(id) {
  id = Number(id);
  const p = produit(id);
  if (etat.favoris.includes(id)) {
    etat.favoris = etat.favoris.filter(f => f !== id);
    toast("Retiré des favoris");
  } else {
    etat.favoris.push(id);
    toast(`${esc(p?.nom || "Produit")} ajouté aux favoris`);
  }
  ecrireStockage("elan_favoris", etat.favoris);
  majCompteurs();
  $$(`[data-fav="${id}"]`).forEach(b => b.classList.toggle("actif", etat.favoris.includes(id)));
  if (location.hash.startsWith("#/favoris")) router();
}

function majCompteurs() {
  const n = nbArticles();
  $("#nb-panier").textContent = n;
  $("#nb-panier").hidden = n === 0;
  const f = etat.favoris.filter(id => produit(id)).length;
  $("#nb-favoris").textContent = f;
  $("#nb-favoris").hidden = f === 0;
}

function ouvrirPanier() {
  dessinerPanier();
  $("#voile").hidden = false;
  $("#tiroir-panier").classList.add("ouvert");
  $("#tiroir-panier").setAttribute("aria-hidden", "false");
}
function fermerPanier() {
  $("#voile").hidden = true;
  $("#tiroir-panier").classList.remove("ouvert");
  $("#tiroir-panier").setAttribute("aria-hidden", "true");
}

function dessinerPanier() {
  const lignes = lignesPanier();
  $("#tiroir-panier").innerHTML = `
    <div class="tiroir-tete">
      <h3>Panier <span>(${nbArticles()})</span></h3>
      <button class="fermer" data-fermer-panier aria-label="Fermer le panier">${ICONES.croix(18)}</button>
    </div>
    <div class="tiroir-corps">
      ${lignes.length ? `<div class="livraison-barre">La livraison est offerte sur toute votre commande.</div>` + lignes.map(({ p, q }) => `
        <div class="ligne-panier">
          <div data-voir="${p.id}">${photo(p.image, p.nom, 240)}</div>
          <div>
            <h4 data-voir="${p.id}">${esc(p.nom)}</h4>
            <small>${esc(p.categorie)} · ${mad(p.prix_cents)}</small>
            <div class="quantite petite">
              <button data-qte="${p.id}" data-delta="-1" aria-label="Diminuer">−</button><span>${q}</span><button data-qte="${p.id}" data-delta="1" aria-label="Augmenter">+</button>
            </div>
          </div>
          <div class="droite">
            <span class="prix">${mad(p.prix_cents * q)}</span>
            <button class="btn-retirer" data-retirer="${p.id}">Retirer</button>
          </div>
        </div>`).join("") : `<div style="padding-top:40px">${etatVide({ icone: "sac", titre: "Votre panier est vide", texte: "Les articles que vous ajoutez apparaîtront ici.", bouton: "" })}
          <div style="text-align:center;margin-top:20px"><button class="btn btn-noir" data-fermer-panier data-aller="#/boutique">Découvrir la boutique</button></div></div>`}
    </div>
    ${lignes.length ? `
    <div class="tiroir-pied">
      <div class="total-ligne"><span>Sous-total</span><span>${mad(totalPanier())}</span></div>
      <div class="total-ligne"><span>Livraison</span><span class="offert">Offerte</span></div>
      <div class="total-ligne grand"><span>Total</span><span>${mad(totalPanier())}</span></div>
      <button class="btn btn-noir btn-large" data-commander>Passer la commande ${ICONES.fleche(16)}</button>
      <div style="text-align:center;margin-top:16px"><button class="btn btn-lien" data-fermer-panier>Continuer mes achats</button></div>
    </div>` : ""}`;
}

// ---------------------------------------------------------------------------
// Compte
// ---------------------------------------------------------------------------
function dessinerMenuCompte() {
  $("#menu-compte").innerHTML = etat.user ? `
    <div class="qui"><b>${esc(etat.user.nom)}</b><small>${esc(etat.user.email)}</small></div>
    <a href="#/commandes">Mes commandes</a>
    <a href="#/favoris">Mes favoris</a>
    <button data-deconnexion>Se déconnecter</button>` : `
    <div class="qui"><b>Bienvenue</b><small>Connectez-vous pour commander</small></div>
    <a href="#/connexion">Se connecter</a>
    <a href="#/inscription">Créer un compte</a>`;
}

async function deconnexion() {
  await api("/api/deconnexion", { method: "POST" }).catch(() => {});
  etat.user = null;
  dessinerMenuCompte();
  toast("Vous êtes déconnecté");
  location.hash = "#/";
}

function exigerConnexion(suite) {
  if (etat.user) return true;
  sessionStorage.setItem("elan_suite", suite);
  location.hash = "#/connexion";
  toast("Connectez-vous pour continuer");
  return false;
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------
function pageAccueil() {
  const parVentes = [...etat.produits].sort((a, b) => b.ventes - a.ventes || b.prix_cents - a.prix_cents);
  const comptes = {};
  etat.produits.forEach(p => { comptes[p.categorie] = (comptes[p.categorie] || 0) + 1; });
  const cats = categoriesTriees().slice(0, 5);
  const nouveautes = etat.produits.filter(p => p.nouveau).slice(0, 4);

  page.innerHTML = `
    <section class="heros">
      ${photo(VISUELS.heros, "Nouvelle collection", 2000)}
      <div class="heros-texte">
        <span class="surtitre">Collection 2026</span>
        <h1>Les essentiels,<br>réinventés.</h1>
        <p>Mode, high-tech, maison, beauté et sport. Une sélection exigeante, livrée chez vous en 48 h.</p>
        <div class="heros-boutons">
          <a href="#/boutique" class="btn btn-blanc">Découvrir la boutique ${ICONES.fleche(16)}</a>
          <a href="#/boutique?tri=ventes" class="btn btn-contour-clair">Meilleures ventes</a>
        </div>
      </div>
    </section>

    <div class="conteneur">
      <div class="bande">
        <div>${ICONES.camion(20)} Livraison offerte en 48 h</div>
        <div>${ICONES.retour(20)} Retours gratuits sous 14 jours</div>
        <div>${ICONES.cadenas(20)} Paiement sécurisé</div>
        <div>${ICONES.bulle(20)} Service client 6 j / 7</div>
      </div>

      <section class="section">
        <div class="section-titre revele">
          <div><span class="surtitre">Univers</span><h2>Explorer par catégorie</h2></div>
          <a href="#/boutique" class="btn btn-contour btn-petit">Tout voir</a>
        </div>
        <div class="grille-cat">
          ${cats.map(c => `
            <a class="tuile-cat revele" href="#/boutique?cat=${encodeURIComponent(c)}">
              ${photo(VISUELS.categories[c] || etat.produits.find(p => p.categorie === c)?.image, c, 1100)}
              <div class="legende">
                <div><h3>${esc(c)}</h3><small>${comptes[c]} produit${comptes[c] > 1 ? "s" : ""}</small></div>
                <span class="rond">${ICONES.fleche(18)}</span>
              </div>
            </a>`).join("")}
        </div>
      </section>

      <section class="section">
        <div class="section-titre revele">
          <div><span class="surtitre">Sélection</span><h2>Les plus demandés</h2><p>Classés en direct selon les ventes de la boutique.</p></div>
          <a href="#/boutique?tri=ventes" class="btn btn-contour btn-petit">Voir plus</a>
        </div>
        ${grille(parVentes.slice(0, 8))}
      </section>

      <section class="section">
        <div class="editorial revele">
          ${photo(VISUELS.editorial, "Univers sport", 1400)}
          <div class="editorial-texte">
            <span class="surtitre">Bien-être</span>
            <h2>Bougez à votre rythme.</h2>
            <p>Tapis, haltères, vélo et accessoires : tout pour s'entraîner à la maison comme en plein air.</p>
            <a href="#/boutique?cat=Sport" class="btn btn-noir">Découvrir le sport ${ICONES.fleche(16)}</a>
          </div>
        </div>
      </section>

      ${nouveautes.length ? `
      <section class="section">
        <div class="section-titre revele"><div><span class="surtitre">Nouveautés</span><h2>Derniers arrivés</h2></div></div>
        ${grille(nouveautes)}
      </section>` : ""}

      <section class="section newsletter revele">
        <span class="surtitre">Newsletter</span>
        <h2>Restez informé</h2>
        <p>Nouveautés et offres en avant-première, une fois par semaine.</p>
        <form id="form-newsletter">
          <input type="email" required placeholder="Votre adresse e-mail" aria-label="Votre adresse e-mail">
          <button class="btn btn-noir btn-petit" type="submit">S'inscrire</button>
        </form>
      </section>
    </div>`;

  $("#form-newsletter").addEventListener("submit", e => {
    e.preventDefault();
    const champ = e.target.querySelector("input");
    ecrireStockage("elan_newsletter", champ.value);
    toast("Merci, vous êtes inscrit à la newsletter");
    champ.value = "";
  });
}

function pageBoutique(params) {
  const cat = params.get("cat") || "";
  const q = (params.get("q") || "").trim();
  const tri = params.get("tri") || "pertinence";
  const plafond = Math.ceil(Math.max(0, ...etat.produits.map(p => p.prix_cents)) / 10000) * 100;
  const prixMax = Math.min(Number(params.get("max")) || plafond, plafond);

  let liste = etat.produits.filter(p =>
    (!cat || p.categorie === cat) &&
    (!q || `${p.nom} ${p.description} ${p.categorie}`.toLowerCase().includes(q.toLowerCase())) &&
    p.prix_cents <= prixMax * 100);
  const tris = {
    "pertinence": (a, b) => categoriesTriees().indexOf(a.categorie) - categoriesTriees().indexOf(b.categorie) || a.prix_cents - b.prix_cents,
    "ventes": (a, b) => b.ventes - a.ventes,
    "prix-asc": (a, b) => a.prix_cents - b.prix_cents,
    "prix-desc": (a, b) => b.prix_cents - a.prix_cents,
    "nom": (a, b) => a.nom.localeCompare(b.nom),
  };
  liste.sort(tris[tri] || tris.pertinence);

  const comptes = {};
  etat.produits.forEach(p => { comptes[p.categorie] = (comptes[p.categorie] || 0) + 1; });
  const titre = q ? `« ${esc(q)} »` : cat ? esc(cat) : tri === "ventes" ? "Meilleures ventes" : "Tous les produits";
  const filtresActifs = cat || q || params.get("max") || tri !== "pertinence";

  page.innerHTML = `
    <div class="conteneur">
      <div class="tete-catalogue">
        <h1>${titre}</h1>
        <p>${liste.length} produit${liste.length > 1 ? "s" : ""}${q ? " trouvé" + (liste.length > 1 ? "s" : "") : ""}</p>
      </div>
      <div class="barre-filtres">
        <div class="puces">
          <button class="puce ${!cat ? "actif" : ""}" data-filtre-cat="">Tout<small>${etat.produits.length}</small></button>
          ${categoriesTriees().map(c => `<button class="puce ${c === cat ? "actif" : ""}" data-filtre-cat="${esc(c)}">${esc(c)}<small>${comptes[c]}</small></button>`).join("")}
        </div>
        <div class="reglages">
          <label class="curseur-prix">Prix max
            <input type="range" id="prix-max" min="100" max="${plafond}" step="100" value="${prixMax}" aria-label="Prix maximum">
            <b id="prix-max-texte">${formatMad.format(prixMax)}</b>
          </label>
          <select class="select" id="tri" aria-label="Trier">
            <option value="pertinence">Trier par catégorie</option>
            <option value="ventes">Meilleures ventes</option>
            <option value="prix-asc">Prix croissant</option>
            <option value="prix-desc">Prix décroissant</option>
            <option value="nom">Nom, A à Z</option>
          </select>
          ${filtresActifs ? `<button class="btn btn-lien" data-aller="#/boutique">Réinitialiser</button>` : ""}
        </div>
      </div>
      ${liste.length ? grille(liste) : etatVide({ icone: "loupe", titre: "Aucun produit trouvé", texte: "Essayez un autre mot-clé, une autre catégorie ou un prix plus élevé.", bouton: "Voir tous les produits" })}
    </div>`;

  $("#tri").value = tri;
  const majParams = changements => {
    const p = new URLSearchParams(params);
    Object.entries(changements).forEach(([k, v]) => (v ? p.set(k, v) : p.delete(k)));
    location.hash = "#/boutique" + (p.toString() ? "?" + p : "");
  };
  $("#tri").addEventListener("change", e => majParams({ tri: e.target.value === "pertinence" ? "" : e.target.value }));
  $$("[data-filtre-cat]").forEach(b => b.addEventListener("click", () => majParams({ cat: b.dataset.filtreCat })));
  const curseur = $("#prix-max");
  curseur.addEventListener("input", () => { $("#prix-max-texte").textContent = formatMad.format(curseur.value); });
  curseur.addEventListener("change", () => majParams({ max: Number(curseur.value) >= plafond ? "" : curseur.value }));
  $("#champ-recherche").value = q;
}

function pageProduit(id) {
  const p = produit(id);
  if (!p) return pageIntrouvable();
  suivre("product_view", p.id);
  let quantite = 1;
  const fav = etat.favoris.includes(p.id);
  const similaires = etat.produits.filter(x => x.categorie === p.categorie && x.id !== p.id).slice(0, 4);

  page.innerHTML = `
    <div class="conteneur">
      <nav class="fil"><a href="#/">Accueil</a><span>/</span><a href="#/boutique?cat=${encodeURIComponent(p.categorie)}">${esc(p.categorie)}</a><span>/</span><span>${esc(p.nom)}</span></nav>
      <div class="fiche">
        <div class="fiche-galerie">${photo(p.image, p.nom, 1400)}</div>
        <div class="fiche-infos">
          <span class="surtitre">${esc(p.categorie)}</span>
          <h1>${esc(p.nom)}</h1>
          <div class="prix">${mad(p.prix_cents)}</div>
          <p class="desc">${esc(p.description || "")}.</p>
          <p class="stock">En stock · expédié sous 24 h</p>
          <span class="libelle">Quantité</span>
          <div class="achat">
            <div class="quantite"><button id="moins" aria-label="Diminuer">−</button><span id="qte">1</span><button id="plus" aria-label="Augmenter">+</button></div>
            <button class="btn btn-noir" id="ajouter">Ajouter au panier</button>
            <button class="btn-fav ${fav ? "actif" : ""}" data-fav="${p.id}" aria-label="Favori">${ICONES.coeur(19)}</button>
          </div>
          <button class="btn btn-contour btn-large" id="acheter">Acheter maintenant</button>
          <div class="details">
            <details open><summary>Livraison et retours</summary><p>Livraison offerte partout au Maroc sous 48 h. Retour gratuit sous 14 jours, remboursement sous 5 jours ouvrés.</p></details>
            <details><summary>Paiement sécurisé</summary><p>Paiement par carte bancaire, données chiffrées. Aucune information bancaire n'est conservée.</p></details>
            <details><summary>Service client</summary><p>Notre équipe vous répond du lundi au samedi, de 9 h à 19 h.</p></details>
          </div>
        </div>
      </div>
      ${similaires.length ? `
        <section class="section">
          <div class="section-titre revele"><div><span class="surtitre">Vous aimerez aussi</span><h2>Dans la même catégorie</h2></div></div>
          ${grille(similaires)}
        </section>` : ""}
    </div>`;

  const majQte = d => { quantite = Math.max(1, Math.min(20, quantite + d)); $("#qte").textContent = quantite; };
  $("#moins").addEventListener("click", () => majQte(-1));
  $("#plus").addEventListener("click", () => majQte(1));
  $("#ajouter").addEventListener("click", () => ajouterAuPanier(p.id, quantite));
  $("#acheter").addEventListener("click", () => {
    ajouterAuPanier(p.id, quantite, { silencieux: true });
    if (exigerConnexion("#/commande")) location.hash = "#/commande";
  });
}

function pageFavoris() {
  const liste = etat.favoris.map(produit).filter(Boolean);
  page.innerHTML = `
    <div class="conteneur">
      <div class="tete-catalogue" style="display:flex;justify-content:space-between;align-items:flex-end;gap:20px;flex-wrap:wrap">
        <div><h1>Favoris</h1><p>${liste.length} produit${liste.length > 1 ? "s" : ""} mis de côté</p></div>
        ${liste.length ? `<button class="btn btn-noir" id="tout-ajouter">Tout ajouter au panier</button>` : ""}
      </div>
      ${liste.length ? grille(liste) : etatVide({ icone: "coeur", titre: "Aucun favori pour l'instant", texte: "Touchez le cœur d'un produit pour le retrouver ici." })}
    </div>`;
  $("#tout-ajouter")?.addEventListener("click", () => {
    liste.forEach(p => ajouterAuPanier(p.id, 1, { silencieux: true }));
    toast(`${liste.length} produit${liste.length > 1 ? "s" : ""} ajouté${liste.length > 1 ? "s" : ""} au panier`);
    ouvrirPanier();
  });
}

function pageAuth(mode) {
  if (etat.user) { location.hash = "#/commandes"; return; }
  const inscription = mode === "inscription";
  page.innerHTML = `
    <div class="auth">
      <div class="auth-visuel">
        ${photo(VISUELS.auth, "Élan", 1400)}
        <div class="texte">
          <h2>${inscription ? "Bienvenue chez Élan" : "Content de vous revoir"}</h2>
          <p>${inscription ? "Créez votre compte pour commander, suivre vos livraisons et retrouver vos favoris." : "Retrouvez votre panier, vos favoris et l'historique de vos commandes."}</p>
        </div>
      </div>
      <form class="auth-form" id="form-auth" novalidate>
        <span class="surtitre">${inscription ? "Inscription" : "Connexion"}</span>
        <h1>${inscription ? "Créer un compte" : "Se connecter"}</h1>
        <p class="sous">${inscription ? "Déjà client ?" : "Nouveau chez Élan ?"} <a href="#/${inscription ? "connexion" : "inscription"}">${inscription ? "Se connecter" : "Créer un compte"}</a></p>
        <div class="alerte alerte-erreur" id="erreur-auth" hidden></div>
        ${inscription ? `<div class="champ"><label for="nom">Nom complet</label><input id="nom" autocomplete="name"></div>` : ""}
        <div class="champ"><label for="email">Adresse e-mail</label><input id="email" type="email" autocomplete="email"></div>
        <div class="champ"><label for="mdp">Mot de passe</label><input id="mdp" type="password" autocomplete="${inscription ? "new-password" : "current-password"}">
          ${inscription ? `<span class="aide">Au moins 8 caractères, dont une lettre et un chiffre.</span>` : ""}</div>
        ${inscription ? `<div class="champ"><label for="mdp2">Confirmer le mot de passe</label><input id="mdp2" type="password" autocomplete="new-password"></div>` : ""}
        <button class="btn btn-noir btn-large" type="submit" id="btn-auth" style="margin-top:8px">${inscription ? "Créer mon compte" : "Se connecter"}</button>
      </form>
    </div>`;

  $("#form-auth").addEventListener("submit", async e => {
    e.preventDefault();
    const erreur = $("#erreur-auth");
    const montrer = m => { erreur.textContent = m; erreur.hidden = false; };
    erreur.hidden = true;
    const email = $("#email").value.trim(), mdp = $("#mdp").value;
    if (!email || !mdp) return montrer("Remplissez tous les champs.");
    if (inscription) {
      if ($("#nom").value.trim().length < 2) return montrer("Indiquez votre nom complet.");
      if (mdp !== $("#mdp2").value) return montrer("Les deux mots de passe ne correspondent pas.");
    }
    const bouton = $("#btn-auth");
    boutonChargement(bouton, true);
    try {
      etat.user = inscription
        ? await api("/api/inscription", { method: "POST", body: { nom: $("#nom").value, email, mot_de_passe: mdp } })
        : await api("/api/connexion", { method: "POST", body: { email, mot_de_passe: mdp } });
      dessinerMenuCompte();
      toast(inscription ? `Bienvenue, ${esc(etat.user.nom)}` : `Bonjour, ${esc(etat.user.nom)}`);
      const suite = sessionStorage.getItem("elan_suite");
      sessionStorage.removeItem("elan_suite");
      location.hash = suite || "#/";
    } catch (err) {
      boutonChargement(bouton, false);
      montrer(err.message);
    }
  });
}

function etapes(n) {
  const noms = ["Panier", "Livraison et paiement", "Confirmation"];
  return `<div class="etapes">${noms.map((nom, i) => `
    ${i ? '<span class="etape-sep"></span>' : ""}
    <span class="etape ${i < n ? "fait" : i === n ? "encours" : ""}"><b>${i < n ? "✓" : i + 1}</b>${nom}</span>`).join("")}</div>`;
}

function recapLignes(lignes) {
  return lignes.map(({ p, q }) => `
    <div class="recap-ligne">
      <div style="position:relative">${photo(p.image, p.nom, 200)}<span class="qte">${q}</span></div>
      <div>${esc(p.nom)}<small>${mad(p.prix_cents)} × ${q}</small></div>
      <span class="prix">${mad(p.prix_cents * q)}</span>
    </div>`).join("");
}

function pageCommande() {
  if (!exigerConnexion("#/commande")) return;
  const lignes = lignesPanier();
  if (!lignes.length) {
    page.innerHTML = `<div class="conteneur">${etapes(0)}${etatVide({ icone: "sac", titre: "Votre panier est vide", texte: "Ajoutez des produits avant de passer commande." })}</div>`;
    return;
  }
  const adresse = lireStockage("elan_adresse", {});
  page.innerHTML = `
    <div class="conteneur">
      ${etapes(1)}
      <form class="checkout" id="form-commande" novalidate>
        <div>
          <div class="bloc">
            <h2>Adresse de livraison</h2>
            <div class="grille-champs">
              <div class="champ"><label for="l-nom">Nom complet</label><input id="l-nom" autocomplete="name" value="${esc(adresse.nom || etat.user.nom)}"><span class="aide"></span></div>
              <div class="champ"><label for="l-tel">Téléphone</label><input id="l-tel" type="tel" autocomplete="tel" placeholder="06 12 34 56 78" value="${esc(adresse.tel || "")}"><span class="aide"></span></div>
              <div class="champ large"><label for="l-adresse">Adresse</label><input id="l-adresse" autocomplete="street-address" placeholder="Numéro, rue, quartier" value="${esc(adresse.adresse || "")}"><span class="aide"></span></div>
              <div class="champ"><label for="l-ville">Ville</label><select id="l-ville">${VILLES.map(v => `<option ${v === adresse.ville ? "selected" : ""}>${v}</option>`).join("")}</select></div>
              <div class="champ"><label for="l-cp">Code postal</label><input id="l-cp" inputmode="numeric" placeholder="20000" value="${esc(adresse.cp || "")}"><span class="aide"></span></div>
            </div>
          </div>
          <div class="bloc">
            <h2>Paiement</h2>
            <div class="champ" style="margin-bottom:18px"><label for="c-moyen">Moyen de paiement</label>
              <select id="c-moyen">
                <option value="carte">Carte bancaire</option>
                <option value="portefeuille">Portefeuille électronique</option>
                <option value="paiement_livraison">Paiement à la livraison</option>
              </select><span class="aide">Démonstration : l'encaissement est simulé immédiatement, quel que soit le moyen choisi.</span></div>
            <div id="champs-carte">
            <div class="carte-bancaire">
              <div class="haut"><span class="puce"></span><span>VISA</span></div>
              <div class="numero" id="apercu-numero">4242 4242 4242 4242</div>
              <div class="bas"><span id="apercu-nom">${esc(etat.user.nom)}</span><span id="apercu-exp">12/28</span></div>
            </div>
            <div class="grille-champs">
              <div class="champ large"><label for="c-num">Numéro de carte</label><input id="c-num" inputmode="numeric" autocomplete="off" value="4242 4242 4242 4242" maxlength="19"><span class="aide">Carte de test : paiement simulé, aucune somme n'est débitée.</span></div>
              <div class="champ large"><label for="c-nom">Nom sur la carte</label><input id="c-nom" autocomplete="off" value="${esc(etat.user.nom)}"><span class="aide"></span></div>
              <div class="champ"><label for="c-exp">Expiration (MM/AA)</label><input id="c-exp" inputmode="numeric" autocomplete="off" value="12/28" maxlength="5"><span class="aide"></span></div>
              <div class="champ"><label for="c-cvc">Code de sécurité</label><input id="c-cvc" inputmode="numeric" autocomplete="off" value="123" maxlength="4"><span class="aide"></span></div>
            </div>
            </div>
            <label class="interrupteur" style="margin-top:22px">
              <input type="checkbox" id="refus"><span class="piste"></span>
              Simuler un refus du paiement (démonstration de l'alerte « échecs de paiement »)
            </label>
          </div>
        </div>
        <aside class="recap">
          <h2>Récapitulatif</h2>
          ${recapLignes(lignes)}
          <hr>
          <div class="total-ligne"><span>Sous-total</span><span>${mad(totalPanier())}</span></div>
          <div class="total-ligne"><span>Livraison</span><span class="offert">Offerte</span></div>
          <div class="total-ligne grand"><span>Total</span><span>${mad(totalPanier())}</span></div>
          <div class="alerte alerte-erreur" id="erreur-paiement" hidden style="margin-bottom:14px"></div>
          <button class="btn btn-noir btn-large" type="submit" id="btn-payer">Payer ${mad(totalPanier())}</button>
          <div class="securite">${ICONES.cadenas(14)} Paiement chiffré et sécurisé</div>
          <div style="text-align:center;margin-top:12px"><button type="button" class="btn btn-lien" data-ouvrir-panier>Modifier le panier</button></div>
        </aside>
      </form>
    </div>`;

  // Un champ corrigé perd son état d'erreur
  $$("#form-commande .champ input, #form-commande .champ select").forEach(champ =>
    champ.addEventListener("input", () => {
      const bloc = champ.closest(".champ");
      if (!bloc.classList.contains("erreur")) return;
      bloc.classList.remove("erreur");
      const aide = bloc.querySelector(".aide");
      if (aide) aide.textContent = aide.dataset.base ?? "";
    }));

  $("#c-moyen").addEventListener("change", e => { $("#champs-carte").hidden = e.target.value !== "carte"; });

  // Mise en forme de la carte pendant la saisie
  const num = $("#c-num"), exp = $("#c-exp");
  num.addEventListener("input", () => {
    num.value = num.value.replace(/\D/g, "").slice(0, 16).replace(/(\d{4})(?=\d)/g, "$1 ");
    $("#apercu-numero").textContent = num.value || "•••• •••• •••• ••••";
  });
  exp.addEventListener("input", () => {
    exp.value = exp.value.replace(/\D/g, "").slice(0, 4).replace(/^(\d{2})(\d)/, "$1/$2");
    $("#apercu-exp").textContent = exp.value || "MM/AA";
  });
  $("#c-nom").addEventListener("input", e => { $("#apercu-nom").textContent = e.target.value || "Nom"; });
  $("#c-cvc").addEventListener("input", e => { e.target.value = e.target.value.replace(/\D/g, ""); });

  $("#form-commande").addEventListener("submit", async e => {
    e.preventDefault();
    if (!validerCommande()) return;
    ecrireStockage("elan_adresse", {
      nom: $("#l-nom").value, tel: $("#l-tel").value, adresse: $("#l-adresse").value, ville: $("#l-ville").value, cp: $("#l-cp").value,
    });
    const bouton = $("#btn-payer"), erreur = $("#erreur-paiement");
    erreur.hidden = true;
    boutonChargement(bouton, true, "Paiement en cours…");
    try {
      if (!etat.commandeEnAttente) {
        const commande = await api("/api/commandes", {
          method: "POST",
          body: { lignes: lignesPanier().map(({ p, q }) => ({ product_id: p.id, quantite: q })), ville: $("#l-ville").value, moyen_paiement: $("#c-moyen").value },
        });
        etat.commandeEnAttente = commande.id;
      }
      await new Promise(r => setTimeout(r, 900)); // le temps de « contacter la banque »
      await api(`/api/commandes/${etat.commandeEnAttente}/payer`, { method: "POST", body: { refus_banque: $("#refus").checked, moyen_paiement: $("#c-moyen").value } });
      const id = etat.commandeEnAttente;
      sessionStorage.setItem("elan_derniere", JSON.stringify({ id, lignes: lignesPanier().map(({ p, q }) => ({ id: p.id, q })), total: totalPanier(), ville: $("#l-ville").value }));
      etat.panier = {};
      sauverPanier();
      location.hash = `#/confirmation/${id}`;
    } catch (err) {
      boutonChargement(bouton, false);
      if (err.statut === 401) { exigerConnexion("#/commande"); return; }
      erreur.innerHTML = `${esc(err.message)}${err.statut === 402 ? `<br><small>Votre commande n° ${etat.commandeEnAttente} est conservée : vous pouvez réessayer.</small>` : ""}`;
      erreur.hidden = false;
      if (err.statut === 409) { etat.commandeEnAttente = null; chargerProduits().then(majCompteurs); }
    }
  });
}

function validerCommande() {
  let ok = true;
  const regle = (id, test, message) => {
    const champ = $(id).closest(".champ");
    const valide = test($(id).value.trim());
    champ.classList.toggle("erreur", !valide);
    const aide = champ.querySelector(".aide");
    if (aide) {
      aide.dataset.base ??= aide.textContent;
      aide.textContent = valide ? aide.dataset.base : message;
    }
    if (!valide && ok) { $(id).focus(); ok = false; }
  };
  regle("#l-nom", v => v.length >= 2, "Indiquez le nom du destinataire.");
  regle("#l-tel", v => /^(0|212)[5-7]\d{8}$/.test(v.replace(/\D/g, "")), "Numéro marocain attendu, par exemple 06 12 34 56 78.");
  regle("#l-adresse", v => v.length >= 6, "Indiquez une adresse complète.");
  regle("#l-cp", v => /^\d{5}$/.test(v), "5 chiffres, par exemple 20000.");
  if ($("#c-moyen").value === "carte") {
  regle("#c-num", v => v.replace(/\s/g, "").length === 16, "16 chiffres attendus.");
  regle("#c-nom", v => v.length >= 2, "Indiquez le nom inscrit sur la carte.");
  regle("#c-exp", v => {
    const m = v.match(/^(\d{2})\/(\d{2})$/);
    if (!m || +m[1] < 1 || +m[1] > 12) return false;
    return new Date(2000 + +m[2], +m[1], 1) > new Date();
  }, "Date invalide ou carte expirée.");
  regle("#c-cvc", v => /^\d{3,4}$/.test(v), "3 ou 4 chiffres.");
  }
  if (!ok) toast("Vérifiez les champs signalés", "erreur");
  return ok;
}

function pageConfirmation(id) {
  const derniere = JSON.parse(sessionStorage.getItem("elan_derniere") || "null");
  const infos = derniere && String(derniere.id) === String(id) ? derniere : null;
  const lignes = infos ? infos.lignes.map(l => ({ p: produit(l.id), q: l.q })).filter(l => l.p) : [];
  page.innerHTML = `
    <div class="conteneur">
      ${etapes(3)}
      <div class="confirmation">
        <div class="coche"><svg viewBox="0 0 24 24"><path d="M5 13l4 4L19 7" stroke-linecap="round" stroke-linejoin="round"/></svg></div>
        <h1>Merci pour votre commande</h1>
        <p>Commande n° <b>${esc(id)}</b> confirmée.${infos ? ` Livraison prévue à ${esc(infos.ville)} sous 48 h.` : ""}</p>
        ${lignes.length ? `
          <div class="recap">${recapLignes(lignes)}<hr>
            <div class="total-ligne grand" style="margin-bottom:0"><span>Total payé</span><span>${mad(infos.total)}</span></div>
          </div>` : ""}
        <div class="boutons-centre">
          <a href="#/commandes" class="btn btn-noir">Suivre ma commande</a>
          <a href="#/boutique" class="btn btn-contour">Continuer mes achats</a>
        </div>
      </div>
    </div>`;
}

async function pageCommandes() {
  if (!exigerConnexion("#/commandes")) return;
  page.innerHTML = `<div class="conteneur"><div class="squelette" style="height:100px;margin-top:56px"></div><div class="squelette" style="height:200px;margin-top:16px"></div></div>`;
  let commandes;
  try { commandes = await api("/api/commandes"); } catch (err) {
    if (err.statut === 401) { etat.user = null; dessinerMenuCompte(); exigerConnexion("#/commandes"); return; }
    page.innerHTML = `<div class="conteneur" style="padding-top:56px">${etatVide({ titre: "Impossible de charger vos commandes", texte: esc(err.message), bouton: "Réessayer", lien: "#/commandes" })}</div>`;
    return;
  }
  const payees = commandes.filter(c => c.statut === "PAYEE");
  const libelles = { PAYEE: "Payée", EN_ATTENTE: "En attente de paiement", ANNULEE: "Annulée" };
  page.innerHTML = `
    <div class="conteneur">
      <div class="tete-catalogue" style="border:0;padding-bottom:24px"><h1>Mes commandes</h1><p>Bonjour ${esc(etat.user.nom)}, voici l'historique de vos achats.</p></div>
      <div class="stats-compte">
        <div class="stat"><span>Commandes</span><b>${commandes.length}</b></div>
        <div class="stat"><span>Payées</span><b>${payees.length}</b></div>
        <div class="stat"><span>Total dépensé</span><b>${mad(payees.reduce((s, c) => s + c.total_cents, 0))}</b></div>
      </div>
      ${commandes.length ? commandes.map(c => `
        <div class="commande">
          <div class="commande-tete">
            <div><h3>Commande n° ${c.id}</h3><small>${new Date(c.created_at).toLocaleString("fr-FR", { dateStyle: "long", timeStyle: "short" })}</small></div>
            <span class="statut statut-${c.statut}">${libelles[c.statut]}</span>
          </div>
          <div class="commande-articles">
            ${c.lignes.map(l => `<div class="article-mini" data-voir="${l.product_id}">${photo(l.image, l.nom, 160)}<div>${esc(l.nom)}<small>Quantité ${l.quantite}</small></div></div>`).join("")}
          </div>
          <div class="commande-pied">
            <div><span class="total">${mad(c.total_cents)}</span>${c.echecs ? `<small>${c.echecs} paiement${c.echecs > 1 ? "s" : ""} refusé${c.echecs > 1 ? "s" : ""}</small>` : ""}</div>
            <div style="display:flex;gap:10px;flex-wrap:wrap">
              ${c.statut === "EN_ATTENTE" ? `
                <button class="btn btn-contour btn-petit" data-annuler="${c.id}">Annuler</button>
                <button class="btn btn-noir btn-petit" data-payer="${c.id}" data-total="${c.total_cents}">Payer ${mad(c.total_cents)}</button>` : `
                <button class="btn btn-contour btn-petit" data-recommander='${JSON.stringify(c.lignes.map(l => [l.product_id, l.quantite]))}'>Commander à nouveau</button>`}
            </div>
          </div>
        </div>`).join("") : etatVide({ titre: "Aucune commande pour l'instant", texte: "Vos achats apparaîtront ici.", bouton: "Commencer mes achats" })}
    </div>`;
}

async function payerCommandeExistante(id, total) {
  const choix = await modale({
    titre: `Payer la commande n° ${id}`,
    texte: `Montant : <b>${mad(total)}</b>, carte de test se terminant par 4242.`,
    contenu: `<label class="interrupteur"><input type="checkbox" id="refus-modale"><span class="piste"></span>Simuler un refus de la banque</label>`,
    boutons: [
      { texte: "Fermer", valeur: () => null },
      { texte: "Payer", classe: "btn-noir", valeur: fond => ({ refus: fond.querySelector("#refus-modale").checked }) },
    ],
  });
  if (!choix) return;
  try {
    await api(`/api/commandes/${id}/payer`, { method: "POST", body: { refus_banque: choix.refus } });
    toast(`Commande n° ${id} payée, merci`);
  } catch (err) {
    toast(esc(err.message), "erreur");
  }
  pageCommandes();
}

async function annulerCommande(id) {
  const ok = await modale({
    titre: "Annuler cette commande ?",
    texte: `La commande n° ${id} sera annulée. Vous pourrez toujours commander à nouveau.`,
    boutons: [{ texte: "Garder", valeur: () => false }, { texte: "Annuler la commande", classe: "btn-noir", valeur: () => true }],
  });
  if (!ok) return;
  try {
    await api(`/api/commandes/${id}/annuler`, { method: "POST" });
    if (etat.commandeEnAttente === id) etat.commandeEnAttente = null;
    toast(`Commande n° ${id} annulée`);
  } catch (err) { toast(esc(err.message), "erreur"); }
  pageCommandes();
}

function pageIntrouvable() {
  page.innerHTML = `<div class="conteneur" style="padding-top:56px">${etatVide({ icone: "loupe", titre: "Page introuvable", texte: "Ce produit ou cette page n'existe plus.", bouton: "Retour à l'accueil", lien: "#/" })}</div>`;
}

// ---------------------------------------------------------------------------
// Navigation
// ---------------------------------------------------------------------------
function router() {
  const [chemin, requete] = (location.hash.slice(1) || "/").split("?");
  const params = new URLSearchParams(requete || "");
  const morceaux = chemin.split("/").filter(Boolean);
  const nom = morceaux[0] || "accueil";
  fermerPanier();
  $("#menu-compte").hidden = true;
  if (nom !== "boutique") $("#champ-recherche").value = "";

  const catActive = params.get("cat") || "";
  $$(".nav-principale a").forEach(a => a.classList.toggle("actif", nom === "boutique" &&
    (a.dataset.nav === "boutique" ? !catActive && !params.get("q") : a.dataset.cat === catActive)));

  const pages = {
    accueil: pageAccueil,
    boutique: () => pageBoutique(params),
    produit: () => pageProduit(morceaux[1]),
    favoris: pageFavoris,
    connexion: () => pageAuth("connexion"),
    inscription: () => pageAuth("inscription"),
    commande: pageCommande,
    confirmation: () => pageConfirmation(morceaux[1]),
    commandes: pageCommandes,
  };
  const resultat = (pages[nom] || pageIntrouvable)();
  window.scrollTo({ top: 0, behavior: "instant" });
  Promise.resolve(resultat).then(reveler);
}

function dessinerNavigation() {
  $("#nav-cats").innerHTML = categoriesTriees().map(c =>
    `<a href="#/boutique?cat=${encodeURIComponent(c)}" data-cat="${esc(c)}">${esc(c)}</a>`).join("");
}

// Un seul écouteur pour tous les boutons générés dans les pages
document.addEventListener("click", e => {
  const cible = e.target.closest("[data-fav],[data-ajout],[data-voir],[data-qte],[data-retirer],[data-commander],[data-fermer-panier],[data-ouvrir-panier],[data-aller],[data-deconnexion],[data-payer],[data-annuler],[data-recommander]");
  if (!cible) {
    if (!e.target.closest(".menu-compte")) $("#menu-compte").hidden = true;
    return;
  }
  const d = cible.dataset;
  if (d.fav) { e.stopPropagation(); return basculerFavori(d.fav); }
  if (d.ajout) {
    e.stopPropagation();
    ajouterAuPanier(d.ajout);
    cible.classList.add("ok"); cible.textContent = "Ajouté ✓";
    setTimeout(() => { cible.classList.remove("ok"); cible.textContent = "Ajouter au panier"; }, 1400);
    return;
  }
  if (d.qte) return changerQuantite(d.qte, Number(d.delta));
  if (d.retirer) { const p = produit(d.retirer); changerQuantite(d.retirer, -(etat.panier[d.retirer] || 0)); return toast(`${esc(p?.nom || "Produit")} retiré du panier`); }
  if (d.commander !== undefined) { fermerPanier(); if (exigerConnexion("#/commande")) location.hash = "#/commande"; return; }
  if (d.ouvrirPanier !== undefined) return ouvrirPanier();
  if (d.deconnexion !== undefined) return deconnexion();
  if (d.payer) return payerCommandeExistante(Number(d.payer), Number(d.total));
  if (d.annuler) return annulerCommande(Number(d.annuler));
  if (d.recommander) {
    JSON.parse(d.recommander).forEach(([id, q]) => produit(id) && ajouterAuPanier(id, q, { silencieux: true }));
    toast("Articles ajoutés au panier");
    return ouvrirPanier();
  }
  if (d.fermerPanier !== undefined) { fermerPanier(); if (d.aller) location.hash = d.aller; return; }
  if (d.aller) { if (location.hash === d.aller) router(); else location.hash = d.aller; return; }
  if (d.voir) { fermerPanier(); location.hash = `#/produit/${d.voir}`; }
});

$("#btn-panier").addEventListener("click", ouvrirPanier);
$("#voile").addEventListener("click", fermerPanier);
document.addEventListener("keydown", e => { if (e.key === "Escape") { fermerPanier(); $("#menu-compte").hidden = true; } });
$("#btn-compte").addEventListener("click", e => {
  e.stopPropagation();
  dessinerMenuCompte();
  $("#menu-compte").hidden = !$("#menu-compte").hidden;
});
$("#form-recherche").addEventListener("submit", e => {
  e.preventDefault();
  const q = $("#champ-recherche").value.trim();
  location.hash = "#/boutique" + (q ? "?q=" + encodeURIComponent(q) : "");
});
window.addEventListener("hashchange", router);
window.addEventListener("scroll", () => $("#entete").classList.toggle("defile", window.scrollY > 10), { passive: true });

// ---------------------------------------------------------------------------
// Démarrage
// ---------------------------------------------------------------------------
async function chargerProduits() {
  etat.produits = await api("/api/produits");
}

(async function demarrer() {
  page.innerHTML = `<div class="squelette" style="height:70vh;margin:14px;border-radius:22px"></div>`;
  try {
    const [user] = await Promise.all([api("/api/moi"), chargerProduits()]);
    etat.user = user;
  } catch {
    page.innerHTML = `<div class="conteneur" style="padding-top:56px">${etatVide({ titre: "La boutique démarre", texte: "Le serveur ou la base de données n'est pas encore prêt. Réessayez dans quelques secondes.", bouton: "" })}
      <div style="text-align:center;margin-top:-40px"><button class="btn btn-noir" onclick="location.reload()">Réessayer</button></div></div>`;
    return;
  }
  sauverPanier();
  dessinerMenuCompte();
  dessinerNavigation();
  majCompteurs();
  if (!sessionStorage.getItem("elan_visite")) { suivre("page_view"); sessionStorage.setItem("elan_visite", "1"); }
  router();
})();
