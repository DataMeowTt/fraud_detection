"""
Fraud Detection Dashboard API: business / fraud-operations metrics read from the real-time pipeline's
Iceberg tables (Glue database fraud: decision_transactions, raw_transactions, accounts, dlq_records) through Athena.
Answers are cached for 5 minutes; time windows come from the Iceberg metadata (lake_stats.py).

Run: uvicorn app:app --port 8000
"""
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from routes import accounts, alerts, batch, generator, intelligence, model_health, overview, rule_editor, rules, system

app = FastAPI(title="Fraud Detection Dashboard API", version="3.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

for module in (system, overview, intelligence, rules, alerts, accounts, model_health, batch, generator, rule_editor):
    app.include_router(module.router)
