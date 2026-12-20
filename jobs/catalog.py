"""Catalogue de métadonnées : confronte governance/catalog.yaml au lakehouse réel.

1. détecte les écarts de schéma (colonnes non documentées / documentées mais absentes) ;
2. génère governance/register_tables.sql (CREATE TABLE ... USING DELTA LOCATION ... COMMENT ...
   TBLPROPERTIES) exécuté par le Spark Thrift Server : le catalogue est interrogeable en SQL ;
3. publie serving.data_catalog (consultable dans Superset) ;
4. génère docs/catalogue.md (dictionnaire de données + lignage).
"""
import os

import yaml
from pyspark.sql import Row

from common import config
from common.spark import exists, get_spark, read, write_serving

GOV = os.environ.get("GOVERNANCE_DIR", "/opt/governance")
if not os.path.exists(GOV):
    GOV = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "governance")
DOCS = os.path.join(os.path.dirname(GOV), "docs")
cat = yaml.safe_load(open(os.path.join(GOV, "catalog.yaml"), encoding="utf-8"))
spark = get_spark("catalog")

rows, ddl, md, drift = [], [], [], []
md.append("# Catalogue de données — ELAN\n\n_Généré par `jobs/catalog.py` depuis `governance/catalog.yaml`._\n")
md.append("## Lignage\n\n```mermaid\nflowchart LR\n")
for name, t in cat["tables"].items():
    for up in t.get("upstream", []):
        md.append(f'  {up.replace(":", "_").replace(".", "_")}["{up}"] --> {name.replace(".", "_")}["{name}"]\n')
md.append("```\n")


def q(s):
    return str(s).replace("'", "''")


for name, t in cat["tables"].items():
    layer, table = name.split(".")
    present = exists(spark, layer, table)
    actual = {f.name: f.dataType.simpleString() for f in read(spark, layer, table).schema.fields} if present else {}
    documented = t.get("columns", {}) or {}
    if present and documented:
        missing_doc = sorted(set(actual) - set(documented))
        missing_tbl = sorted(set(documented) - set(actual))
        if missing_doc or missing_tbl:
            drift.append((name, missing_doc, missing_tbl))
    nrows = read(spark, layer, table).count() if present else 0
    rows.append(Row(table_name=name, couche=layer, description=t["description"], proprietaire=cat["owners"][t["owner"]],
                    classification=t["classification"], retention=str(t["retention"]),
                    amont=", ".join(t.get("upstream", [])), nb_colonnes=len(actual), nb_lignes=nrows,
                    chemin=config.path(layer, table), present=present))
    props = {"layer": layer, "owner": t["owner"], "classification": t["classification"], "retention": t["retention"],
             "upstream": ",".join(t.get("upstream", []))}
    if present:
        ddl.append(f"CREATE DATABASE IF NOT EXISTS {layer};")
        ddl.append(f"DROP TABLE IF EXISTS {name};")
        ddl.append(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION '{config.path(layer, table)}'\n"
               f"  COMMENT '{q(t['description'])}'\n  TBLPROPERTIES ("
                   + ", ".join(f"'{k}'='{q(v)}'" for k, v in props.items()) + ");")
    for col, d in documented.items():
        desc = d["desc"] if isinstance(d, dict) else d
        if col in actual:
            ddl.append(f"ALTER TABLE {name} ALTER COLUMN `{col}` COMMENT '{q(desc)}';")
    md.append(f"\n## `{name}`\n\n{t['description']}\n\n| Propriété | Valeur |\n|---|---|\n"
              f"| Couche | {layer} |\n| Propriétaire | {cat['owners'][t['owner']]} |\n"
              f"| Classification | {t['classification']} |\n| Rétention | {t['retention']} |\n"
              f"| Amont | {', '.join(t.get('upstream', []))} |\n| Lignes | {nrows:,} |\n")
    if documented:
        md.append("\n| Colonne | Type | Description | Classification |\n|---|---|---|---|\n")
        for col, d in documented.items():
            desc = d["desc"] if isinstance(d, dict) else d
            cls = d.get("classification", "—") if isinstance(d, dict) else "—"
            md.append(f"| `{col}` | {actual.get(col, 'absente')} | {desc} | {cls} |\n")

with open(os.path.join(GOV, "register_tables.sql"), "w", encoding="utf-8") as f:
    f.write("-- Généré par jobs/catalog.py : exécuté par le Spark Thrift Server au démarrage\n")
    f.write("\n".join(ddl) + "\n")
os.makedirs(DOCS, exist_ok=True)
with open(os.path.join(DOCS, "catalogue.md"), "w", encoding="utf-8") as f:
    f.write("".join(md))
write_serving(spark.createDataFrame(rows), "data_catalog")

print(f"Catalogue : {len(rows)} tables, {sum(r.present for r in rows)} présentes dans le lakehouse")
for name, nd, nt in drift:
    print(f"  DÉRIVE {name} : non documentées={nd} absentes={nt}")
if not drift:
    print("  Aucune dérive de schéma.")
