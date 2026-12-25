"""Logique métier partagée par le streaming, le batch et le rejeu Kappa.

Une seule implémentation de chaque règle : c'est ce qui évite de dupliquer la logique
entre deux chemins de code (le risque principal de l'architecture Lambda).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import config

EVENT_TYPES = [
    "session_start", "page_view", "add_to_cart", "remove_from_cart",
    "order_created", "payment_succeeded", "payment_failed",
]
CATEGORIES = ["Textile", "Maison", "Beauté", "Épicerie", "Électronique", "Mode", "Sport"]

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("user_id", T.LongType()),
    T.StructField("device", T.StringType()),
    T.StructField("traffic_source", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("qty", T.IntegerType()),
    T.StructField("order_id", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("payment_method", T.StringType()),
    T.StructField("producer", T.StringType()),
    T.StructField("schema_version", T.IntegerType()),
])


# --------------------------------------------------------------------------- Bronze
def bronze_from_kafka(kafka_df: DataFrame) -> DataFrame:
    """Kafka -> Bronze : message brut, sans perte, avec horodatage d'ingestion et source."""
    return (
        kafka_df.select(
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
        )
        .withColumn("ingestion_ts", F.current_timestamp())
            .withColumn("source", F.when(F.col("topic").rlike("^(pg|commerce)[.]"), F.lit("debezium-cdc"))
                    .otherwise(F.lit("kafka-events")))
        .withColumn("ingest_date", F.to_date("ingestion_ts"))
    )


# --------------------------------------------------------------------------- Silver : événements
def parse_events(bronze: DataFrame) -> DataFrame:
    parsed = bronze.filter(F.col("topic") == config.EVENTS_TOPIC).select(
        F.from_json("value", EVENT_SCHEMA).alias("e"), "value", "kafka_ts", "ingestion_ts", "source",
        "partition", "offset",
    )
    events = parsed.select(
        "e.*",
        F.to_timestamp("e.event_ts").alias("event_time"),
        F.col("value").alias("_raw"), "kafka_ts", "ingestion_ts", "source",
        F.col("partition").alias("_partition"), F.col("offset").alias("_offset"),
    ).drop("event_ts")
    # Contrat canonique commerce, y compris lors de la relecture d'un journal
    # provenant d'une ancienne version du producteur.
    commerce = F.col("producer").rlike(r"^[^-]+-(boutique|webapp|generator)$")
    for key in ("session_id", "product_id", "order_id"):
        events = events.withColumn(key, F.when(commerce, F.regexp_replace(F.col(key), r"^[A-Z]+-", "ELAN-")).otherwise(F.col(key)))
    return events.withColumn("producer", F.regexp_replace("producer", r"^[^-]+-(boutique|webapp|generator)$", "commerce-$1"))


# Règles de qualité. Chaque règle existe sous deux formes :
#  - expression SQL ligne à ligne (pour router les lignes invalides en quarantaine) ;
#  - expectation Great Expectations (pour le rapport de qualité du lot).
QUALITY_RULES = [
    {"name": "event_id_non_nul", "sql": "event_id IS NOT NULL",
     "ge": ("expect_column_values_to_not_be_null", {"column": "event_id"})},
    {"name": "event_time_valide", "sql": "event_time IS NOT NULL AND event_time <= current_timestamp() + INTERVAL 5 MINUTES",
     "ge": ("expect_column_values_to_not_be_null", {"column": "event_time"})},
    {"name": "event_type_connu", "sql": "event_type IN ('" + "','".join(EVENT_TYPES) + "')",
     "ge": ("expect_column_values_to_be_in_set", {"column": "event_type", "value_set": EVENT_TYPES})},
    {"name": "session_id_non_nul", "sql": "session_id IS NOT NULL",
     "ge": ("expect_column_values_to_not_be_null", {"column": "session_id"})},
    {"name": "prix_positif", "sql": "price IS NULL OR price BETWEEN 0.01 AND 100000",
     "ge": ("expect_column_values_to_be_between", {"column": "price", "min_value": 0.01, "max_value": 100000})},
    {"name": "quantite_positive", "sql": "qty IS NULL OR qty BETWEEN 1 AND 100",
     "ge": ("expect_column_values_to_be_between", {"column": "qty", "min_value": 1, "max_value": 100})},
    {"name": "montant_commande_positif",
     "sql": "event_type NOT IN ('order_created','payment_succeeded','payment_failed') OR (amount > 0 AND order_id IS NOT NULL)",
     "ge": ("expect_column_values_to_be_between", {"column": "amount", "min_value": 0.01, "max_value": 1000000})},
    {"name": "categorie_connue", "sql": "category IS NULL OR category IN ('" + "','".join(CATEGORIES) + "')",
     "ge": ("expect_column_values_to_be_in_set", {"column": "category", "value_set": CATEGORIES})},
]


def quality_flags(df: DataFrame) -> DataFrame:
    """Ajoute _errors (liste des règles violées) et _valid."""
    checks = [F.when(~F.coalesce(F.expr(r["sql"]), F.lit(False)), F.lit(r["name"])) for r in QUALITY_RULES]
    return (df.withColumn("_errors", F.filter(F.array(*checks), lambda x: x.isNotNull()))
              .withColumn("_valid", F.size("_errors") == 0))


def pseudonymize(col: Column) -> Column:
    """HMAC-like SHA-256 avec secret : identifiant stable mais non réversible sans la clé (RGPD)."""
    return F.when(col.isNull(), F.lit(None)).otherwise(
        F.sha2(F.concat(F.lit(config.PSEUDO_SECRET), F.lit("|"), col.cast("string")), 256))


def to_silver_events(valid: DataFrame) -> DataFrame:
    return (
        valid.withColumn("user_key", pseudonymize(F.col("user_id")))
        .withColumn("is_bot", (F.col("device") == "bot") | (F.col("traffic_source") == "crawler"))
        .withColumn("event_date", F.to_date("event_time"))
        .select("event_id", "event_type", "event_time", "event_date", "session_id", "user_key", "device",
                "traffic_source", "city", "product_id", "category", "price", "qty", "order_id", "amount",
                "payment_method", "producer", "is_bot", "ingestion_ts", "source")
    )


# --------------------------------------------------------------------------- Silver : CDC Debezium
CDC_SCHEMAS = {
    "orders": T.StructType([
        T.StructField("id", T.StringType()), T.StructField("user_id", T.LongType()),
        T.StructField("session_id", T.StringType()), T.StructField("status", T.StringType()),
        T.StructField("total", T.DoubleType()), T.StructField("payment_method", T.StringType()),
        T.StructField("city", T.StringType()), T.StructField("created_at", T.StringType()),
        T.StructField("updated_at", T.StringType())]),
    "order_lines": T.StructType([
        T.StructField("order_id", T.StringType()), T.StructField("product_id", T.StringType()),
        T.StructField("name", T.StringType()), T.StructField("category", T.StringType()),
        T.StructField("qty", T.IntegerType()), T.StructField("unit_price", T.DoubleType())]),
    "products": T.StructType([
        T.StructField("id", T.StringType()), T.StructField("name", T.StringType()),
        T.StructField("category", T.StringType()), T.StructField("price", T.DoubleType()),
        T.StructField("active", T.BooleanType()), T.StructField("updated_at", T.StringType())]),
    "users": T.StructType([
        T.StructField("id", T.LongType()), T.StructField("full_name", T.StringType()),
        T.StructField("email", T.StringType()), T.StructField("role", T.StringType()),
        T.StructField("active", T.BooleanType()), T.StructField("city", T.StringType()),
        T.StructField("birth_year", T.IntegerType()), T.StructField("consent_marketing", T.BooleanType()),
        T.StructField("created_at", T.StringType()), T.StructField("deleted_at", T.StringType())]),
}


def parse_cdc(bronze: DataFrame, table: str) -> DataFrame:
    schema = T.StructType([
        T.StructField("before", CDC_SCHEMAS[table]), T.StructField("after", CDC_SCHEMAS[table]),
        T.StructField("op", T.StringType()), T.StructField("ts_ms", T.LongType()),
    ])
    p = bronze.filter(F.col("topic") == f"pg.app.{table}").select(
        F.from_json("value", schema).alias("c"), "offset", "partition")
    # op : c=insert, u=update, d=delete, r=snapshot. Pour un delete on garde l'image "before".
    current = p.select(
        F.when(F.col("c.op") == "d", F.col("c.before")).otherwise(F.col("c.after")).alias("r"),
        F.col("c.op").alias("_op"), F.col("c.ts_ms").alias("_cdc_ts_ms"),
        (F.col("partition") * F.lit(10**12) + F.col("offset")).alias("_cdc_seq"),
    ).filter(F.col("r").isNotNull()).select("r.*", "_op", "_cdc_ts_ms", "_cdc_seq")
    from common.commerce_cdc import parse_commerce
    return current.unionByName(parse_commerce(bronze, table))


def silver_customers(users_cdc: DataFrame) -> DataFrame:
    """Clients pseudonymisés : ni nom, ni e-mail, âge en tranche."""
    age = F.year(F.current_date()) - F.col("birth_year")
    return users_cdc.filter(F.col("role") == "Client").select(
        pseudonymize(F.col("id")).alias("user_key"),
        F.col("city"),
        F.when(age < 25, "18-24").when(age < 35, "25-34").when(age < 50, "35-49")
         .when(age.isNotNull(), "50+").alias("age_band"),
        (F.col("consent_marketing") & F.col("active") & F.col("deleted_at").isNull()).alias("consent_marketing"),
        F.to_timestamp("created_at").alias("signup_ts"),
        (F.col("deleted_at").isNotNull() | (F.col("_op") == "d")).alias("is_deleted"),
        "_cdc_seq",
    )


def with_refused_status(orders: DataFrame, payments: DataFrame) -> DataFrame:
    """Une commande en attente dont au moins un paiement a échoué est « paiement refusé ».

    La boutique garde la commande EN_ATTENTE après un refus (le client peut réessayer) :
    le refus n'existe donc que dans la table des paiements.
    """
    refused = (payments.filter((F.col("status") == "ECHOUE") & (F.coalesce("_op", F.lit("c")) != "d"))
               .select(F.col("order_id").alias("id")).distinct().withColumn("_refus", F.lit(True)))
    return (orders.join(refused, "id", "left")
            .withColumn("status", F.when((F.col("status") == "en attente de paiement") & F.col("_refus"),
                                         F.lit("paiement refusé")).otherwise(F.col("status")))
            .drop("_refus"))


# --------------------------------------------------------------------------- Gold : indicateurs
def kpi_measures(df: DataFrame, logic_version: int = config.LOGIC_VERSION) -> DataFrame:
    """Prépare les mesures additives d'un événement.

    v1 : tout le trafic est compté.
    v2 : les robots d'indexation (is_bot) sont exclus des visites et des sessions,
         ce qui corrige le taux de conversion. Changement appliqué à l'historique par rejeu Kafka.
    """
    if logic_version >= 2:
        df = df.filter(~F.col("is_bot"))
    t = F.col("event_type")
    return df.select(
        "event_time", F.coalesce("category", F.lit("Inconnue")).alias("category"),
        (t == "page_view").cast("long").alias("vues"),
        (t == "add_to_cart").cast("long").alias("paniers"),
        (t == "order_created").cast("long").alias("commandes"),
        (t == "payment_succeeded").cast("long").alias("payees"),
        (t == "payment_failed").cast("long").alias("echecs"),
        (t == "session_start").cast("long").alias("sessions"),
        F.when(t == "payment_succeeded", F.col("amount")).otherwise(0.0).alias("ca"),
    )


MEASURES = ["vues", "paniers", "commandes", "payees", "echecs", "sessions", "ca"]


def business_events(df: DataFrame) -> DataFrame:
    return df.filter(F.col("producer").startswith("commerce-")) if config.BUSINESS_SOURCE == "commerce" else df


def compute_kpis(df: DataFrame, grain: str = "minute", logic_version: int = config.LOGIC_VERSION) -> DataFrame:
    """KPI par fenêtre et catégorie + ligne « Toutes » (ROLLUP). grain = minute | hour | day."""
    m = kpi_measures(df, logic_version).withColumn("window_start", F.date_trunc(grain, "event_time"))
    agg = m.rollup("window_start", "category").agg(*[F.sum(c).alias(c) for c in MEASURES])
    return (agg.filter(F.col("window_start").isNotNull())
               .withColumn("category", F.coalesce("category", F.lit("Toutes")))
               .withColumn("ca", F.round("ca", 2))
               .withColumn("logic_version", F.lit(logic_version)))
