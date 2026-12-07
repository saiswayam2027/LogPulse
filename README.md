# LogPulse – Predictive Incident Intelligence

Multi-agent AI system that analyses historical application and infrastructure logs to detect anomalies, correlate events, predict failures and recommend actions.

> Status: scaffold (hackathon Day 1). See [CLAUDE.md](CLAUDE.md) for architecture and design decisions.

## Pipeline

Analysis → Correlation → Prediction → Recommendation (deterministic), plus an LLM-routed Advisor chat. Statistics detect; the LLM explains.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                  # add GEMINI_API_KEY (optional)
streamlit run app/main.py                             # not implemented yet
```

Docker Compose setup: TODO.

## Layout

`configs/` `ingest/` `tools/` `agents/` `app/` `data/` `docs/` `tests/`
