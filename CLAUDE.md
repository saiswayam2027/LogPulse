# LogPulse – Predictive Incident Intelligence

Bosch BGSW hackathon project. A multi-agent AI system that analyses historical application + infrastructure logs to detect anomalies, correlate events, predict failures and recommend actions.

**Status:** scaffold only (Day 1 checkpoint). No logic implemented yet.

## Stack

- Python 3.11, pandas
- DuckDB (+ Parquet) as the analytical store
- Drain3 for log template mining
- scikit-learn for statistical / ML detection
- LangGraph for agent orchestration
- Gemini 3.5 Flash as the LLM, configured via `.env`
- Streamlit + Plotly for the UI
- Docker Compose for packaging

## Repo layout

| Folder | Purpose |
|---|---|
| `configs/` | One YAML per dataset (format, regex/fields, timestamp format, level map, label adapter) |
| `ingest/` | Generic config-driven parser + small per-dataset label adapters |
| `tools/` | Analysis functions over DuckDB (also exposed to the Advisor as read-only tools) |
| `agents/` | LangGraph nodes and the typed shared state |
| `app/` | Streamlit UI |
| `data/` | Raw logs, Parquet, DuckDB file. **Gitignored** |
| `docs/` | `data_profile.md`, `findings.md` |
| `tests/` | pytest suite |

## Common schema (`logs` table)

`ts, dataset, service, host, level, component, template_id, template, message, latency_ms, status, instance_id, request_id, step_seconds, step_name, is_anomalous`

`step_seconds`/`step_name` hold per-step durations from lines like "Took X seconds to <step>" (distinct from request `latency_ms`).

Fields a dataset lacks are NULL. `is_anomalous` holds ground-truth labels where a dataset provides them (set by label adapters) and is never used for detection.

## Anomaly schema

```
id, service, start, end,
type: error_spike | latency | volume_drop | new_pattern | instance_lifecycle
severity: 0-1
signals[]      # which statistical signals fired
evidence[]     # concrete log lines supporting the finding
early_warning: bool
summary
```

Every anomaly MUST carry evidence lines.

## Principles

1. **One generic, config-driven parser.** Dataset specifics live only in `configs/*.yaml` and small label adapters. No dataset-specific branches in parser code.
2. **Fallback mode** for unknown formats: whole line = `message`, auto-detect timestamp, keyword-based `level`.
3. **Statistics detect, the LLM explains.** The LLM never reads raw logs — only findings plus their evidence lines — and may query DuckDB only through read-only tools.
4. **Typed shared state.** Agents communicate exclusively through a typed LangGraph state object.
5. **Deterministic main pipeline:** Analysis → Correlation → Prediction → Recommendation. LLM-driven routing exists only in the Advisor chat.
6. **The pipeline must work without the LLM.** LLM steps (summaries, explanations) degrade to templated text when the key is missing or the call fails.

## Conventions

- Secrets only in `.env` (see `.env.example`); never commit it.
- DuckDB access for the LLM must be read-only (`read_only=True` connection, SELECT-only guard).
- Keep tools pure and testable: `tools/` functions take a connection + params and return dataframes/typed objects.
- Add tests in `tests/` for every parser config and detector.
