from pathlib import Path

import pandas as pd
import yaml

from ingest.labels import apply_labels
from ingest.parser import parse

ROOT = Path(__file__).resolve().parent.parent
CFG = yaml.safe_load((ROOT / "configs/openstack.yaml").read_text(encoding="utf-8"))
U = "3edec1e4-9678-4a3a-a21b-a145a4ee5e61"
REQ = "req-38101a0b-2096-447d-96ea-a692162415ae"
LINES = [
    f'nova-api.log.1.2017-05-16_13:53:08 2017-05-16 00:00:01.000 25746 INFO nova.osapi_compute.wsgi.server [{REQ} a b - - -] 10.11.10.1 "GET /v2/x/servers/detail HTTP/1.1" status: 200 len: 1893 time: 0.25',
    f"nova-compute.log.2017-05-14_21:27:09 2017-05-16 00:00:00.500 2931 WARN nova.compute.manager [-] [instance: {U}] VM Stopped",
    "nova-compute.log.2017-05-14_21:27:09 2017-05-16 00:00:02.000 2931 ERROR oslo_service.periodic_task",  # empty message
    f"nova-compute.log.2017-05-14_21:27:09 2017-05-16 00:00:03.000 2931 INFO nova.compute.manager [{REQ} a b - - -] [instance: {U}] Took 12.5 seconds to build instance.",
    f'nova-api.log.1.2017-05-16_13:53:08 2017-05-16 00:00:04.000 25746 INFO nova.osapi_compute.wsgi.server [{REQ} a b - - -] 10.11.10.1 "GET /v2/x/servers/{U} HTTP/1.1" status: 200 len: 1 time: 0.1',
    "garbage line",
    "",
]


def _cfg(tmp_path, lines):
    d = tmp_path / "raw"
    d.mkdir()
    (d / "openstack_x.log").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (d / "labels.txt").write_text(f"header\n\n{U}", encoding="utf-8")
    return {**CFG, "input": {**CFG["input"], "dir": "raw"}}


def test_raw_parse_extract_and_labels(tmp_path):
    df, st = parse(_cfg(tmp_path, LINES), tmp_path)
    assert st["lines"] == 6 and st["rejects"] == 1            # blank skipped, garbage rejected
    assert list(df["ts"]) == sorted(df["ts"])                   # sorted
    api = df[df.service == "nova-api"].iloc[0]
    assert api.latency_ms == 250 and api.status == 200 and api.request_id == REQ and api.host == "10.11.10.1"
    vm = df[df.instance_id == U].iloc[0]
    step = df[df.step_name.notna()].iloc[0]
    assert step.step_seconds == 12.5 and step.step_name == "build instance"
    assert df[df.message.str.contains(f"/servers/{U}")].iloc[0].instance_id == U   # URL fallback
    assert vm.level == "WARNING"
    assert (df.level == "ERROR").sum() == 1                      # empty-message line kept
    df, ids = apply_labels(df, {"adapter": "instance_list", "file": "raw/labels.txt"}, tmp_path)
    assert ids == {U} and df.is_anomalous.sum() == 3


def test_structured_csv(tmp_path):
    d = tmp_path / "raw"
    d.mkdir()
    pd.DataFrame([{"LineId": 1, "Logrecord": "nova-api.log.1.2017", "Date": "2017-05-16", "Time": "00:00:00.008",
                   "Pid": 1, "Level": "INFO", "Component": "c", "ADDR": "10.0.0.1", "Content": "status: 200 time: 1.5",
                   "EventId": "E1", "EventTemplate": "status: <*>"}]).to_csv(d / "OpenStack_2k.log_structured.csv", index=False)
    df, st = parse({**CFG, "input": {**CFG["input"], "dir": "raw"}}, tmp_path)
    assert st["mode"] == "structured" and df.iloc[0].service == "nova-api"
    assert df.iloc[0].template_id == "E1" and df.iloc[0].host == "10.0.0.1" and df.iloc[0].latency_ms == 1500


def test_fallback_mode(tmp_path):
    d = tmp_path / "raw"
    d.mkdir()
    (d / "app.log").write_text("2024-01-02 03:04:05,123 something ERROR bad thing\nno time here\n")
    cfg = {"dataset": "x", "input": {"dir": "raw", "glob": "*.log"}}
    df, st = parse(cfg, tmp_path)
    assert st["mode"] == "fallback" and len(df) == 1 and df.iloc[0].level == "ERROR"
    assert st["rejects"] == 1                                    # line without a timestamp
