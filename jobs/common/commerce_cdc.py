"""CDC du schéma ELAN vers les contrats Silver communs.

Les identifiants ELAN sont préfixés et les clients utilisent des identifiants
négatifs avant pseudonymisation pour éviter tout mélange avec les données démo.
"""
from pyspark.sql import functions as F, types as T

FIELDS = {
    "users": "id:long,nom:string,email:string,role:string,active:boolean,created_at:string,city:string,birth_year:int,consent_marketing:boolean,deleted_at:string",
    "products": "id:long,nom:string,categorie:string,prix_cents:long,active:boolean",
    "orders": "id:long,customer_id:long,statut:string,total_cents:long,created_at:string,updated_at:string,session_id:string,payment_method:string,city:string",
    "order_lines": "order_id:long,product_id:long,quantite:int,prix_unitaire_cents:long",
    "payments": "id:long,order_id:long,statut:string,montant_cents:long,created_at:string",
}
TYPES = {"long": T.LongType, "string": T.StringType, "boolean": T.BooleanType, "int": T.IntegerType}


def rows(bronze, table):
    schema = T.StructType([T.StructField(n, TYPES[t]()) for n, t in
                           (field.split(":") for field in FIELDS[table].split(","))])
    envelope = T.StructType([T.StructField("before", schema), T.StructField("after", schema),
                             T.StructField("op", T.StringType()), T.StructField("ts_ms", T.LongType())])
    parsed = (bronze.filter(F.col("topic") == "commerce.public." + table)
              .select(F.from_json("value", envelope).alias("c"), "partition", "offset"))
    return (parsed.select(F.when(F.col("c.op") == "d", F.col("c.before")).otherwise(F.col("c.after")).alias("r"),
                          F.col("c.op").alias("_op"), F.col("c.ts_ms").alias("_cdc_ts_ms"),
                          (F.col("partition") * F.lit(10**12) + F.col("offset")).alias("_cdc_seq"))
            .filter(F.col("r").isNotNull()).select("r.*", "_op", "_cdc_ts_ms", "_cdc_seq"))


def prefixed(prefix, column):
    return F.concat(F.lit(prefix), F.col(column).cast("string"))


def parse_commerce(bronze, table):
    p = rows(bronze, table)
    meta = ["_op", "_cdc_ts_ms", "_cdc_seq"]
    null = F.lit(None).cast("string")
    if table == "users":
        return p.select((-F.col("id")).alias("id"), F.col("nom").alias("full_name"), "email",
                        F.when(F.col("role") == "CLIENT", "Client")
                         .when(F.col("role") == "ADMIN", "Administrateur").otherwise("Commercial").alias("role"),
                        "active", "city", "birth_year", "consent_marketing", "created_at", "deleted_at", *meta)
    if table == "products":
        return p.select(prefixed("ELAN-p-", "id").alias("id"), F.col("nom").alias("name"),
                        F.col("categorie").alias("category"), (F.col("prix_cents") / 100.0).alias("price"),
                        "active", F.from_unixtime(F.col("_cdc_ts_ms") / 1000).alias("updated_at"), *meta)
    if table == "orders":
        return p.select(prefixed("ELAN-o-", "id").alias("id"), (-F.col("customer_id")).alias("user_id"),
                        "session_id", F.when(F.col("statut") == "PAYEE", "payée")
                         .when(F.col("statut") == "ANNULEE", "annulée")
                         .otherwise("en attente de paiement").alias("status"),
                        (F.col("total_cents") / 100.0).alias("total"), "payment_method", "city",
                        "created_at", "updated_at", *meta)
    if table == "order_lines":
        return p.select(prefixed("ELAN-o-", "order_id").alias("order_id"),
                        prefixed("ELAN-p-", "product_id").alias("product_id"), null.alias("name"),
                        null.alias("category"), F.col("quantite").alias("qty"),
                        (F.col("prix_unitaire_cents") / 100.0).alias("unit_price"), *meta)
    if table == "payments":
        return p.select(prefixed("ELAN-pay-", "id").alias("id"),
                        prefixed("ELAN-o-", "order_id").alias("order_id"), F.col("statut").alias("status"),
                        (F.col("montant_cents") / 100.0).alias("amount"),
                        F.to_timestamp("created_at").alias("created_at"), *meta)
    raise ValueError(table)
