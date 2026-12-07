"""Generic, config-driven log parser. Dataset specifics live in configs/*.yaml only.

Modes
  raw        - parse lines with cfg['line_regex'], mine templates with Drain3
  structured - map columns of a pre-parsed CSV (Loghub *_structured.csv)
  fallback   - no line_regex: whole line = message, auto-detect timestamp, keyword level
"""
from __future__ import annotations

import hashlib
import re
from pathlib import Path

import pandas as pd

SCHEMA = [
    "ts", "dataset", "service", "host", "level", "component", "template_id", "template",
    "message", "latency_ms", "status", "instance_id", "request_id", "step_seconds", "step_name",
    "is_anomalous",
]
LEVELS = {"WARN": "WARNING", "FATAL": "CRITICAL", "TRACE": "DEBUG", "ERR": "ERROR"}
_FB_TS = re.compile(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:[.,]\d+)?")
_FB_LEVEL = re.compile(r"\b(CRITICAL|FATAL|ERROR|WARN(?:ING)?|INFO|DEBUG|TRACE)\b", re.I)


def _files(cfg: dict, root: Path, pattern: str) -> list[Path]:
    return sorted((root / cfg["input"]["dir"]).glob(pattern))


# ---------------------------------------------------------------- reading
def read_raw(cfg: dict, root: Path) -> tuple[pd.DataFrame, list[str], int]:
    """Returns (frame with _source/ts_raw/pid/level/component/message, rejects, nonblank_lines)."""
    enc = cfg["input"].get("encoding", "utf-8")
    rx = re.compile(cfg["line_regex"]) if cfg.get("line_regex") else None
    rows, rejects, total = [], [], 0
    for f in _files(cfg, root, cfg["input"]["glob"]):
        with open(f, encoding=enc, errors="replace") as fh:
            for n, line in enumerate(fh, 1):
                line = line.rstrip("\r\n")
                if not line.strip():
                    continue
                total += 1
                if rx is None:  # fallback mode
                    m = _FB_TS.search(line)
                    lv = _FB_LEVEL.search(line)
                    rows.append((f.name, m.group(0).replace(",", ".") if m else None, None,
                                 lv.group(1).upper() if lv else "INFO", None, line))
                    continue
                m = rx.match(line)
                if not m:
                    rejects.append(f"{f.name}:{n}\tno_match\t{line}")
                    continue
                g = m.groupdict()
                rows.append((g.get("source") or f.name, g.get("ts"), g.get("pid"),
                             g.get("level"), g.get("component"), g.get("message") or ""))
    df = pd.DataFrame(rows, columns=["_source", "ts_raw", "pid", "level", "component", "message"])
    return df, rejects, total


def read_structured(cfg: dict, root: Path) -> tuple[pd.DataFrame, list[str], int]:
    c = cfg["structured"]
    files = _files(cfg, root, cfg["input"]["structured_csv"])
    df = pd.concat([pd.read_csv(f, dtype=str, keep_default_na=False) for f in files], ignore_index=True)
    out = pd.DataFrame({
        "_source": df[c["logrecord"]],
        "ts_raw": df[c["date"]] + " " + df[c["time"]],
        "level": df[c["level"]],
        "component": df[c["component"]],
        "message": df[c["message"]],
        "template_id": df[c["template_id"]],
        "template": df[c["template"]],
    })
    if c.get("host") in df:
        out["host"] = df[c["host"]].replace("", None)
    return out, [], len(out)


# ---------------------------------------------------------------- templates
def mine_templates(messages: pd.Series, cfg: dict) -> tuple[pd.Series, pd.Series]:
    """Drain3, two passes so every row gets the *final* (merged) template of its cluster."""
    from drain3 import TemplateMiner
    from drain3.masking import MaskingInstruction
    from drain3.template_miner_config import TemplateMinerConfig

    d = cfg.get("drain", {})
    tc = TemplateMinerConfig()
    tc.drain_sim_th = d.get("sim_th", 0.4)
    tc.drain_depth = d.get("depth", 4)
    tc.mask_prefix, tc.mask_suffix = "<", ">"
    tc.masking_instructions = [MaskingInstruction(m["regex"], m["name"]) for m in d.get("masks", [])]
    tc.profiling_enabled = False
    miner = TemplateMiner(config=tc)
    strip = re.compile(d["strip"]) if d.get("strip") else None
    texts = messages.map(lambda s: strip.sub("", s) if strip else s)
    cids = [miner.add_log_message(t)["cluster_id"] for t in texts]
    final = {cid: c.get_template() for cid, c in miner.drain.id_to_cluster.items()}
    tpl = pd.Series([final[c] for c in cids], index=messages.index)
    tid = tpl.map(lambda t: "E" + hashlib.md5(t.encode()).hexdigest()[:8])
    return tid, tpl


# ---------------------------------------------------------------- extraction
def _extract(msgs: pd.Series, patterns: list[str]) -> pd.Series:
    out = pd.Series(pd.NA, index=msgs.index, dtype="object")
    for p in patterns:
        out = out.fillna(msgs.str.extract(p, expand=False))
    return out


# ---------------------------------------------------------------- main entry
def parse(cfg: dict, root: Path, mode: str = "auto") -> tuple[pd.DataFrame, dict]:
    """Returns (frame in common schema + `_source`, stats). is_anomalous is added by labels."""
    if mode == "auto":
        mode = "raw" if _files(cfg, root, cfg["input"]["glob"]) else "structured"
    if mode == "structured":
        df, rejects, total = read_structured(cfg, root)
    else:
        df, rejects, total = read_raw(cfg, root)
    stats = {"mode": mode if cfg.get("line_regex") or mode == "structured" else "fallback",
             "lines": total}

    # timestamp
    fmt = cfg.get("ts_format") if cfg.get("line_regex") or mode == "structured" else None
    ts = pd.to_datetime(df["ts_raw"], format=fmt, errors="coerce")
    bad = ts.isna()
    rejects += [f"{s}\tbad_timestamp\t{m}" for s, m in zip(df.loc[bad, "_source"], df.loc[bad, "message"])]
    df, ts = df[~bad].copy(), ts[~bad]
    df["ts"] = ts
    stats["rejects"] = len(rejects)

    # level, service, message-derived fields
    levels = {**LEVELS, **cfg.get("levels", {})}
    df["level"] = df["level"].fillna("INFO").str.upper().replace(levels)
    sv = cfg.get("service", {}).get("regex")
    df["service"] = df["_source"].str.extract(sv, expand=False) if sv else df["_source"].str.replace(r"\..*$", "", regex=True)
    ex = cfg.get("extract", {})
    for col in ("host", "instance_id", "request_id"):
        if col in ex and (col not in df or df[col].isna().all()):
            df[col] = _extract(df["message"], ex[col]["regex"])
        elif col not in df:
            df[col] = pd.NA
    df["latency_ms"] = pd.to_numeric(_extract(df["message"], ex.get("latency_ms", {}).get("regex", [])), errors="coerce") \
        * ex.get("latency_ms", {}).get("scale", 1)
    df["status"] = pd.to_numeric(_extract(df["message"], ex.get("status", {}).get("regex", [])), errors="coerce").astype("Int32")

    st = ex.get("step", {}).get("regex")
    parts = df["message"].str.extract(st) if st else pd.DataFrame(index=df.index, columns=[0, 1])
    df["step_seconds"] = pd.to_numeric(parts[0], errors="coerce")
    df["step_name"] = parts[1]

    # templates
    if "template" not in df:
        df["template_id"], df["template"] = mine_templates(df["message"], cfg)
    df["dataset"] = cfg["dataset"]

    # normalise: stable sort, drop exact duplicate events
    df = df.sort_values("ts", kind="mergesort")
    before = len(df)
    df = df.drop_duplicates(subset=["ts", "service", "level", "component", "message"])
    stats["duplicates_dropped"] = before - len(df)
    return df.reset_index(drop=True), {**stats, "_rejects": rejects}
