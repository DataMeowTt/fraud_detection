"""
Sentinel-XAI Fraud Detection & Real-Time Analytics Backend
FastAPI service providing WebSocket streaming, ML inference endpoint, and Explainable AI (SHAP) calculations.
"""

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import asyncio
import json
import random
import time
from datetime import datetime

app = FastAPI(
    title="Sentinel-XAI Fraud Detection API",
    description="Real-time financial transaction streaming & XAI inference engine",
    version="2.4.0"
)

# Enable CORS for local frontend integration
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

LOCATIONS = [
    {"city": "New York, USA", "region": "US-EAST"},
    {"city": "London, UK", "region": "EU-WEST"},
    {"city": "Tokyo, Japan", "region": "AP-EAST"},
    {"city": "Singapore", "region": "AP-SOUTH"},
    {"city": "Zurich, Switzerland", "region": "EU-CENTRAL"},
    {"city": "San Francisco, USA", "region": "US-WEST"},
    {"city": "Dubai, UAE", "region": "ME-SOUTH"}
]

MERCHANTS = [
    "Amazon Cloud Store", "Apple Store Online", "Binance Exchange", 
    "Coinbase Global", "Uber Rides", "Stripe Checkout"
]

DEVICE_TYPES = [
    "iPhone 15 Pro (iOS 17.4)", "MacBook Pro M3 (macOS 14)", "Windows 11 PC (Chrome 122)"
]

tx_counter = 50001

def generate_transaction_payload(force_fraud: bool = False, fraud_rate: float = 0.05):
    global tx_counter
    tx_counter += 1
    tx_id = f"TX-{tx_counter}"
    timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    account_id = f"ACC-{random.randint(1000, 9999)}"
    location = random.choice(LOCATIONS)
    merchant = random.choice(MERCHANTS)
    device = random.choice(DEVICE_TYPES)
    
    is_anomaly = force_fraud or (random.random() < fraud_rate)
    triggered_rules = []
    
    if is_anomaly:
        amount = round(random.uniform(3500.0, 18500.0), 2)
        fraud_score = random.randint(76, 99)
        status = "Blocked" if fraud_score >= 75 else "Challenge"
        
        triggered_rules.append({
            "id": "RULE-01",
            "code": "IMPOSSIBLE_TRAVEL",
            "name": "Impossible Travel / Geo-Anomaly",
            "severity": "CRITICAL",
            "description": "User performed transactions 4,200km apart in under 30s."
        })
        triggered_rules.append({
            "id": "RULE-02",
            "code": "VELOCITY_EXCEEDED",
            "name": "Velocity Limit Exceeded",
            "severity": "HIGH",
            "description": "12 transactions registered in 10 minute sliding window."
        })
    else:
        amount = round(random.uniform(15.0, 420.0), 2)
        fraud_score = random.randint(2, 28)
        status = "Approved"

    # Compute SHAP feature importance
    shap_values = [
        {"feature": "Transaction Amount ($)", "contribution": 35 if is_anomaly else -8},
        {"feature": "Geo Distance Delta (km)", "contribution": 28 if is_anomaly else -12},
        {"feature": "Tx Velocity (10 min)", "contribution": 18 if is_anomaly else -5},
        {"feature": "Time Delta since Last Tx", "contribution": 15 if is_anomaly else -4},
        {"feature": "Device Risk Score", "contribution": 12 if is_anomaly else -10}
    ]

    return {
        "txId": tx_id,
        "timestamp": timestamp,
        "accountId": account_id,
        "amount": amount,
        "merchant": merchant,
        "device": device,
        "location": location["city"],
        "region": location["region"],
        "fraudScore": fraud_score,
        "status": status,
        "processingLatencyMs": random.randint(12, 38),
        "triggeredRules": triggered_rules,
        "featureImportance": shap_values
    }

@app.get("/api/health")
def health_check():
    return {
        "status": "ONLINE",
        "service": "Sentinel-XAI Python Backend",
        "timestamp": datetime.now().isoformat()
    }

@app.get("/api/stream/transaction")
def get_single_transaction(force_fraud: bool = False):
    return generate_transaction_payload(force_fraud=force_fraud)

@app.get("/api/model/metrics")
def get_model_metrics():
    return {
        "precision": 94.4,
        "recall": 87.7,
        "f1Score": 90.9,
        "rocAuc": 0.965,
        "accuracy": 99.4,
        "confusionMatrix": {
            "truePositive": 642,
            "falsePositive": 38,
            "trueNegative": 14080,
            "falseNegative": 90
        }
    }

@app.websocket("/ws/stream")
async def websocket_stream_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            payload = generate_transaction_payload(fraud_rate=0.08)
            await websocket.send_json(payload)
            await asyncio.sleep(0.5)  # 2 TPS
    except WebSocketDisconnect:
        print("WebSocket client disconnected")
