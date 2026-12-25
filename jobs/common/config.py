"""Configuration centrale des jobs (chemins du lakehouse, connexions, paramètres)."""
import os

LAKE_ROOT = os.environ.get("LAKE_ROOT", "/lake")
# delta en production ; parquet uniquement pour les tests locaux sans les JAR Delta
LAKE_FORMAT = os.environ.get("LAKE_FORMAT", "delta")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
EVENTS_TOPIC = "ecom.events"
CDC_TOPIC_PATTERN = r"(pg\.app|commerce\.public)\..*"
PSEUDO_SECRET = os.environ.get("PSEUDO_SECRET", "local-dev-secret")
# Version de la logique métier Gold (le rejeu Kappa permet de passer de v1 à v2)
LOGIC_VERSION = int(os.environ.get("LOGIC_VERSION", "1"))
# Un flux sans progression est signalé, puis relancé automatiquement
STREAM_STALLED_AFTER_S = int(os.environ.get("STREAM_STALLED_AFTER_S", "300"))
STREAM_RESTART_AFTER_S = int(os.environ.get("STREAM_RESTART_AFTER_S", "1200"))
BUSINESS_SOURCE = os.environ.get("BUSINESS_SOURCE", "all")

PG = {
    "host": os.environ.get("PG_HOST", "localhost"),
    "port": int(os.environ.get("PG_PORT", "5432")),
    "dbname": os.environ.get("PG_DB", "ecommerce"),
    "user": os.environ.get("PG_SPARK_USER", "spark_writer"),
    "password": os.environ.get("SPARK_DB_PASSWORD", "spark"),
}
JDBC_URL = f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}"
JDBC_PROPS = {"user": PG["user"], "password": PG["password"], "driver": "org.postgresql.Driver"}


def path(layer: str, table: str) -> str:
    return f"{LAKE_ROOT}/{layer}/{table}"


def checkpoint(name: str) -> str:
    return f"{LAKE_ROOT}/_checkpoints/{name}"
