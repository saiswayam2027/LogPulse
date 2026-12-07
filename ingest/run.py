"""Entry point: python -m ingest.run --config configs/openstack.yaml"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd
import yaml

from ingest.labels import apply_labels
from ingest.parser import SCHEMA, parse

ROOT = Path(__file__).resolve().parent.parent

DDL = """(ts TIMESTAMP, dataset VARCHAR, service VARCHAR, host VARCHAR, level VARCHAR, component VARCHAR,
 template_id VARCHAR, template VARCHAR, message VARCHAR, latency_ms DOUBLE, status INTEGER,
 instance_id VARCHAR, request_id VARCHAR, step_seconds DOUBLE, step_name VARCHAR, is_anomalous BOOLEAN)"""


def load_duckdb(df: pd.DataFrame, cfg: dict) -> None:
    """Replace this dataset's rows in the shared `logs` table (other datasets untouched)."""
    path = ROOT / cfg["output"]["duckdb"]
    con = duckdb.connect(str(path))
    con.execute(f"CREATE TABLE IF NOT EXISTS logs {DDL}")
    for col, typ in (("step_seconds", "DOUBLE"), ("step_name", "VARCHAR")):  # migrate older tables
        con.execute(f"ALTER TABLE logs ADD COLUMN IF NOT EXISTS {col} {typ}")
    con.execute("DELETE FROM logs WHERE dataset = ?", [cfg["dataset"]])
    con.register("df_in", df)
    con.execute(f"INSERT INTO logs ({', '.join(SCHEMA)}) SELECT {', '.join(SCHEMA)} FROM df_in")
    con.close()


def report(cfg: dict, stats: dict, label_ids: set) -> None:
    con = duckdb.connect(str(ROOT / cfg["output"]["duckdb"]), read_only=True)
    q = lambda s, *a: con.execute(s, list(a)).fetchall()
    d = cfg["dataset"]
    n = q("SELECT count(*) FROM logs WHERE dataset=?", d)[0][0]
    lo, hi = q("SELECT min(ts), max(ts) FROM logs WHERE dataset=?", d)[0]
    inst, anom_inst, anom_rows, lat, iid = q(
        """SELECT count(DISTINCT instance_id), count(DISTINCT instance_id) FILTER (is_anomalous),
                  count(*) FILTER (is_anomalous), 100.0*count(latency_ms)/count(*), 100.0*count(instance_id)/count(*)
           FROM logs WHERE dataset=?""", d)[0]
    print(f"\n=== {d}: ingest report (mode={stats['mode']}) ===")
    print(f"rows in DuckDB      : {n:,}  (lines read {stats['lines']:,}, duplicates dropped {stats['duplicates_dropped']:,})")
    print(f"rejects             : {stats['rejects']:,}  rate {stats['reject_rate']:.4%}  -> {cfg['output']['rejects']}")
    print(f"time range          : {lo} -> {hi}")
    print("rows per service    :", dict(q("SELECT service, count(*) FROM logs WHERE dataset=? GROUP BY 1 ORDER BY 2 DESC", d)))
    print("rows per level      :", dict(q("SELECT level, count(*) FROM logs WHERE dataset=? GROUP BY 1 ORDER BY 2 DESC", d)))
    print(f"templates           : {q('SELECT count(DISTINCT template_id) FROM logs WHERE dataset=?', d)[0][0]}")
    print(f"instances           : {inst:,}")
    print(f"anomalous instances : {anom_inst} found in data / {len(label_ids)} in label file  ({anom_rows:,} anomalous rows)")
    print(f"rows with latency   : {lat:.1f}%   rows with instance_id: {iid:.1f}%")
    print("steps (n, avg s)    :", {r[0]: (r[1], round(r[2], 2)) for r in q(
        "SELECT step_name, count(*), avg(step_seconds) FROM logs WHERE dataset=? AND step_name IS NOT NULL GROUP BY 1", d)})
    con.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Ingest a dataset into Parquet + DuckDB")
    ap.add_argument("--config", required=True)
    ap.add_argument("--mode", choices=["auto", "raw", "structured"], default="auto")
    args = ap.parse_args(argv)
    cfg = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    out = cfg["output"]
    for k in ("parquet", "duckdb", "rejects"):
        (ROOT / out[k]).parent.mkdir(parents=True, exist_ok=True)

    t0 = time.time()
    df, stats = parse(cfg, ROOT, args.mode)
    rejects = stats.pop("_rejects")
    (ROOT / out["rejects"]).write_text("\n".join(rejects) + ("\n" if rejects else ""), encoding="utf-8")
    stats["reject_rate"] = len(rejects) / max(stats["lines"], 1)

    df, label_ids = apply_labels(df, cfg.get("labels"), ROOT)
    df = df[SCHEMA]
    df.to_parquet(ROOT / out["parquet"], index=False)
    load_duckdb(df, cfg)
    report(cfg, stats, label_ids)
    print(f"done in {time.time() - t0:.1f}s")

    if stats["reject_rate"] >= out.get("max_reject_rate", 0.05):
        print(f"ERROR: reject rate above {out.get('max_reject_rate', 0.05):.0%}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
