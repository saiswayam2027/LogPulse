"""Label adapters: set `is_anomalous` from dataset-specific ground truth.

Labels are used for evaluation only, never for detection.
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def instance_list(df: pd.DataFrame, cfg: dict, root: Path) -> tuple[pd.DataFrame, set[str]]:
    """Text file listing anomalous instance UUIDs (any prose/header lines are ignored)."""
    text = (root / cfg["file"]).read_text(encoding="utf-8", errors="replace")
    ids = {m.lower() for m in UUID_RE.findall(text)}
    df["is_anomalous"] = df["instance_id"].str.lower().isin(ids).fillna(False)
    return df, ids


ADAPTERS = {"instance_list": instance_list}


def apply_labels(df: pd.DataFrame, label_cfg: dict | None, root: Path) -> tuple[pd.DataFrame, set[str]]:
    """Returns (df with is_anomalous, set of labelled ids). No config/file -> all False."""
    df["is_anomalous"] = False
    if not label_cfg or not (root / label_cfg.get("file", "")).is_file():
        return df, set()
    return ADAPTERS[label_cfg["adapter"]](df, label_cfg, root)
