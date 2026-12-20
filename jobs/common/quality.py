"""Contrôles Great Expectations appliqués à l'entrée de la couche Silver."""
from __future__ import annotations

import datetime as dt
import logging

from pyspark.sql import DataFrame

from common.transforms import QUALITY_RULES

log = logging.getLogger("quality")
_CONTEXT = None


def _context():
    global _CONTEXT
    if _CONTEXT is None:
        import os

        os.environ.setdefault("GE_USAGE_STATS", "FALSE")
        import great_expectations as gx

        _CONTEXT = gx.get_context(mode="ephemeral") if hasattr(gx, "get_context") else None
        if _CONTEXT is None:
            raise RuntimeError("great_expectations indisponible")
        try:
            from great_expectations.data_context.types.base import ProgressBarsConfig

            _CONTEXT.variables.progress_bars = ProgressBarsConfig(globally=False)
        except Exception:  # noqa: BLE001
            pass
    return _CONTEXT


def entry_expectations() -> list[tuple[str, dict]]:
    """Suite appliquée aux événements entrant dans Silver (tolérance : 95 % des lignes)."""
    exps = []
    for rule in QUALITY_RULES:
        kind, kwargs = rule["ge"]
        kwargs = dict(kwargs)
        kwargs.setdefault("mostly", 0.95)
        exps.append((kind, kwargs))
    exps.append(("expect_column_values_to_be_unique", {"column": "event_id", "mostly": 0.97}))
    return exps


def build_suite(context, name: str, expectations: list[tuple[str, dict]]):
    from great_expectations.core.expectation_configuration import ExpectationConfiguration

    suite = context.add_or_update_expectation_suite(expectation_suite_name=name)
    suite.expectations = []
    for kind, kwargs in expectations:
        suite.add_expectation(ExpectationConfiguration(expectation_type=kind, kwargs=dict(kwargs)))
    context.add_or_update_expectation_suite(expectation_suite=suite)
    return suite


def validate(df: DataFrame, dataset: str = "events", layer: str = "silver-entree",
             expectations: list[tuple[str, dict]] | None = None) -> list[dict]:
    """Exécute une suite GE sur un DataFrame Spark et renvoie un résultat par expectation."""
    context = _context()
    suite_name = f"{layer}_{dataset}"
    build_suite(context, suite_name, expectations or entry_expectations())
    ds = context.sources.add_or_update_spark("spark_mem")
    asset_name = f"{dataset}_asset"
    try:
        asset = ds.get_asset(asset_name)
    except Exception:  # noqa: BLE001
        asset = ds.add_dataframe_asset(asset_name)
    batch_request = asset.build_batch_request(dataframe=df)
    validator = context.get_validator(batch_request=batch_request, expectation_suite_name=suite_name)
    result = validator.validate(result_format="SUMMARY")
    now = dt.datetime.now(dt.timezone.utc)
    rows = []
    for r in result.results:
        cfg = r.expectation_config
        res = r.result or {}
        rows.append({
            "run_at": now, "layer": layer, "dataset": dataset,
            "expectation": f"{cfg.expectation_type}({cfg.kwargs.get('column', '')})",
            "success": bool(r.success),
            "unexpected": int(res.get("unexpected_count") or 0),
            "element_count": int(res.get("element_count") or 0),
        })
    log.warning("GE %s : %s/%s expectations OK", dataset, sum(x["success"] for x in rows), len(rows))
    return rows
