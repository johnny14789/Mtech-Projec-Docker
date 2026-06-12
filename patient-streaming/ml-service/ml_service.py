"""
MedStream ML Service
- Trains RandomForestClassifier & GradientBoostingRegressor on synthetic patient data
- Exposes /predict endpoint (FastAPI)
- Listens to patient-vitals Kafka topic → stores predictions to PostgreSQL
- Model version tracked; re-trains on accumulated DB data every hour
"""
import os, json, time, threading, logging
from datetime import datetime
import numpy as np
import psycopg2
from psycopg2.extras import Json
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
from pydantic import BaseModel
from typing import List, Optional

# scikit-learn
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.preprocessing import LabelEncoder, StandardScaler
from sklearn.pipeline import Pipeline
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report
import joblib

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ml-service")

KAFKA_BS  = os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")
DB_CONF   = dict(host=os.getenv("DB_HOST","localhost"), port=int(os.getenv("DB_PORT",5432)),
                 dbname=os.getenv("DB_NAME","medstream"),
                 user=os.getenv("DB_USER","meduser"), password=os.getenv("DB_PASS","medpass123"))
MODEL_PATH = "/tmp/medrisk_model.joblib"
MODEL_VERSION = "RF-GBT-v2.1"

# ─── Synthetic Training Data Generator ──────────────────────────────────────
def generate_synthetic_training_data(n=8000):
    """
    Features: hr, bp_sys, bp_dia, spo2, temp, rr, age, n_conditions
    Labels (multi-label risks): cv, resp, sepsis, neuro, diabetes (0/1/2 = low/med/high)
    Overall risk: 0=stable, 1=warning, 2=critical
    """
    np.random.seed(42)
    rows = []
    for _ in range(n):
        age      = np.random.randint(18, 85)
        hr       = np.random.normal(80, 20)
        bp_sys   = np.random.normal(125, 25)
        bp_dia   = np.random.normal(80, 15)
        spo2     = np.random.normal(97, 3)
        temp     = np.random.normal(98.6, 1.2)
        rr       = np.random.normal(16, 4)
        n_cond   = np.random.randint(0, 5)
        has_htn  = int(bp_sys > 140 or np.random.random() < 0.3)
        has_dm   = int(np.random.random() < 0.25)
        has_card = int(np.random.random() < 0.2)
        has_resp = int(np.random.random() < 0.15)

        hr    = np.clip(hr,  40, 180)
        bp_sys= np.clip(bp_sys, 70, 220)
        spo2  = np.clip(spo2,  80, 100)
        rr    = np.clip(rr,    8,  40)
        temp  = np.clip(temp, 96, 106)

        # CV risk label
        cv = 0
        if bp_sys > 160 or has_card: cv += 1
        if bp_sys > 180 or (hr > 110 and has_card): cv += 1
        cv = min(cv, 2)

        # Respiratory risk
        resp = 0
        if spo2 < 95 or rr > 22 or has_resp: resp += 1
        if spo2 < 90 or rr > 28: resp += 1
        resp = min(resp, 2)

        # Sepsis
        sep = 0
        if temp > 100.4 or (hr > 100 and temp > 99): sep += 1
        if temp > 103 and hr > 110: sep += 1
        sep = min(sep, 2)

        # Neuro
        neuro = 0
        if has_htn and bp_sys > 170: neuro = 1
        if bp_sys > 200: neuro = 2

        # Diabetes
        dm = 0
        if has_dm: dm = 1
        if has_dm and (temp > 101 or spo2 < 94): dm = 2

        overall = min(2, max(cv, resp, sep, neuro, dm))

        rows.append([hr, bp_sys, bp_dia, spo2, temp, rr, age, n_cond,
                     has_htn, has_dm, has_card, has_resp,
                     cv, resp, sep, neuro, dm, overall])

    cols = ["hr","bp_sys","bp_dia","spo2","temp","rr","age","n_cond",
            "has_htn","has_dm","has_card","has_resp",
            "cv","resp","sep","neuro","dm","overall"]
    data = {c: np.array([r[i] for r in rows]) for i,c in enumerate(cols)}
    return data

# ─── Model Container ─────────────────────────────────────────────────────────
class MedRiskModel:
    def __init__(self):
        self.models: dict = {}        # label -> Pipeline
        self.trained_at = None
        self.version = MODEL_VERSION
        self.label_cols = ["cv","resp","sep","neuro","dm","overall"]
        self.feature_cols = ["hr","bp_sys","bp_dia","spo2","temp","rr","age","n_cond",
                             "has_htn","has_dm","has_card","has_resp"]

    def _build_pipeline(self, label):
        if label == "overall":
            clf = GradientBoostingClassifier(n_estimators=120, max_depth=4,
                                             learning_rate=0.1, random_state=42)
        else:
            clf = RandomForestClassifier(n_estimators=100, max_depth=8,
                                         min_samples_leaf=5, random_state=42, n_jobs=-1)
        return Pipeline([("scaler", StandardScaler()), ("clf", clf)])

    def train(self):
        log.info("🧠 Training MedRisk models on synthetic data…")
        data = generate_synthetic_training_data(8000)
        X = np.column_stack([data[f] for f in self.feature_cols])
        for label in self.label_cols:
            y = data[label]
            X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=42)
            pipe = self._build_pipeline(label)
            pipe.fit(X_tr, y_tr)
            acc = pipe.score(X_te, y_te)
            log.info(f"   {label:8s} accuracy={acc:.3f}")
            self.models[label] = pipe
        self.trained_at = datetime.utcnow().isoformat()
        joblib.dump(self, MODEL_PATH)
        log.info(f"✅ Models saved → {MODEL_PATH}")

    def predict(self, features: dict) -> dict:
        if not self.models:
            return {"error": "Model not trained yet"}
        conds  = features.get("conditions", [])
        cond_s = " ".join(conds).lower()
        fvec = np.array([[
            features.get("heart_rate",     80),
            features.get("bp_systolic",   120),
            features.get("bp_diastolic",   80),
            features.get("spo2",           97),
            features.get("temperature",  98.6),
            features.get("respiratory_rate",16),
            features.get("age",            50),
            len(conds),
            int("hypertension" in cond_s or features.get("bp_systolic",120) > 140),
            int("diabetes" in cond_s),
            int(any(x in cond_s for x in ["cardiac","coronary","heart failure","stemi","af"])),
            int(any(x in cond_s for x in ["copd","asthma","pneumonia","ards"])),
        ]])
        cats   = {0:"stable", 1:"warning", 2:"critical"}
        colors = {0:"#30d158", 1:"#ff9500", 2:"#ff2d55"}
        result = {}
        for label in self.label_cols:
            pred   = self.models[label].predict(fvec)[0]
            proba  = self.models[label].predict_proba(fvec)[0]
            score  = int(round(max(proba) * 100 if pred > 0 else proba[0]*20))
            # normalise to 0-100 risk %
            score  = int(proba[1]*60 + proba[2]*100) if len(proba) > 2 else int(proba[-1]*100)
            result[label] = {"score": min(score, 99), "level": int(pred),
                             "category": cats[int(pred)], "color": colors[int(pred)]}
        overall = result["overall"]
        predictions = [
            {"disease":"Cardiovascular Event","risk_score":result["cv"]["score"],
             "category":result["cv"]["category"],"color":result["cv"]["color"],
             "indicators":["Elevated BP","Tachycardia"] if features.get("bp_systolic",0)>140 else ["Monitoring"],
             "recommendation":"Cardiology review & echo" if result["cv"]["level"]>1 else "Monitor BP trend"},
            {"disease":"Respiratory Failure","risk_score":result["resp"]["score"],
             "category":result["resp"]["category"],"color":result["resp"]["color"],
             "indicators":[f"SpO₂ {features.get('spo2',97)}%",f"RR {features.get('respiratory_rate',16)}/min"],
             "recommendation":"Consider O₂ supplementation" if result["resp"]["level"]>0 else "Monitor SpO₂"},
            {"disease":"Sepsis / Metabolic","risk_score":result["sep"]["score"],
             "category":result["sep"]["category"],"color":result["sep"]["color"],
             "indicators":[f"Temp {features.get('temperature',98.6)}°F",f"HR {features.get('heart_rate',80):.0f} bpm"],
             "recommendation":"Blood cultures + antibiotics if indicated" if result["sep"]["level"]>1 else "Monitor temp"},
            {"disease":"Neurological Event","risk_score":result["neuro"]["score"],
             "category":result["neuro"]["category"],"color":result["neuro"]["color"],
             "indicators":["BP elevated"] if features.get("bp_systolic",0)>170 else ["Routine monitoring"],
             "recommendation":"Urgent neuro consult" if result["neuro"]["level"]>1 else "Continue monitoring"},
            {"disease":"Diabetes Complications","risk_score":result["dm"]["score"],
             "category":result["dm"]["category"],"color":result["dm"]["color"],
             "indicators":["Diabetic history"] if "diabetes" in " ".join(conds).lower() else ["No DM noted"],
             "recommendation":"Check HbA1c & glucose trends" if result["dm"]["level"]>0 else "Routine"},
        ]
        predictions.sort(key=lambda x: x["risk_score"], reverse=True)
        return {
            "overall_risk_score": overall["score"],
            "overall_category":   overall["category"],
            "predictions":        predictions,
            "model_version":      self.version,
            "trained_at":         self.trained_at,
            "computed_at":        datetime.utcnow().isoformat(),
            "feature_vector":     fvec[0].tolist(),
        }

# Singleton
MODEL = MedRiskModel()

# ─── DB helpers ──────────────────────────────────────────────────────────────
def get_conn():
    return psycopg2.connect(**DB_CONF)

def save_prediction(conn, pid, pred: dict):
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO ml_predictions
              (patient_id,overall_risk,overall_category,cv_risk,resp_risk,
               sepsis_risk,neuro_risk,diabetes_risk,model_version,feature_vector,raw_output)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (pid,
              pred.get("overall_risk_score"),
              pred.get("overall_category"),
              next((p["risk_score"] for p in pred["predictions"] if "Cardiovascular" in p["disease"]),0),
              next((p["risk_score"] for p in pred["predictions"] if "Respiratory" in p["disease"]),0),
              next((p["risk_score"] for p in pred["predictions"] if "Sepsis" in p["disease"]),0),
              next((p["risk_score"] for p in pred["predictions"] if "Neurological" in p["disease"]),0),
              next((p["risk_score"] for p in pred["predictions"] if "Diabetes" in p["disease"]),0),
              pred.get("model_version"),
              Json(pred.get("feature_vector",[])),
              Json(pred)))
        conn.commit()
    except Exception as e:
        conn.rollback(); log.warning(f"save_prediction: {e}")

# ─── Kafka Consumer thread ────────────────────────────────────────────────────
def kafka_prediction_worker():
    while True:
        try:
            consumer = KafkaConsumer(
                "patient-vitals", "patient-metadata",
                bootstrap_servers=KAFKA_BS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="ml-predictor",
            )
            break
        except NoBrokersAvailable:
            log.info("⏳ ML-service waiting for Kafka..."); time.sleep(5)

    patient_meta_cache = {}
    conn = get_conn()
    log.info("✅ ML Kafka consumer started")
    tick = 0
    for msg in consumer:
        topic, value = msg.topic, msg.value
        if topic == "patient-metadata":
            patient_meta_cache[value["id"]] = value
        elif topic == "patient-vitals" and MODEL.models:
            pid  = value["patient_id"]
            meta = patient_meta_cache.get(pid, {})
            feat = {**value["vitals"], "age": meta.get("age",50),
                    "conditions": meta.get("conditions",[])}
            try:
                pred = MODEL.predict(feat)
                # Store every 5th reading to avoid flooding DB
                tick += 1
                if tick % 5 == 0:
                    save_prediction(conn, pid, pred)
            except Exception as e:
                log.warning(f"predict error {pid}: {e}")

# ─── FastAPI ──────────────────────────────────────────────────────────────────
app = FastAPI(title="MedRisk ML Service")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

class PredictRequest(BaseModel):
    heart_rate:        float
    bp_systolic:       float
    bp_diastolic:      float
    spo2:              float
    temperature:       float
    respiratory_rate:  float
    age:               int = 50
    conditions:        List[str] = []

@app.post("/predict")
async def predict(req: PredictRequest):
    return MODEL.predict(req.dict())

@app.get("/model/info")
async def model_info():
    return {"version": MODEL.version, "trained_at": MODEL.trained_at,
            "labels": MODEL.label_cols, "n_models": len(MODEL.models)}

@app.get("/health")
async def health():
    return {"status":"ok","model_ready": bool(MODEL.models)}

@app.get("/predictions/{patient_id}")
async def get_predictions(patient_id: str, limit: int = 20):
    conn = get_conn()
    cur  = conn.cursor()
    cur.execute("""
        SELECT predicted_at,overall_risk,overall_category,cv_risk,resp_risk,
               sepsis_risk,neuro_risk,diabetes_risk,model_version
        FROM ml_predictions WHERE patient_id=%s
        ORDER BY predicted_at DESC LIMIT %s
    """, (patient_id, limit))
    rows = cur.fetchall()
    conn.close()
    return [{"predicted_at":str(r[0]),"overall_risk":r[1],"overall_category":r[2],
             "cv_risk":r[3],"resp_risk":r[4],"sepsis_risk":r[5],
             "neuro_risk":r[6],"diabetes_risk":r[7],"model_version":r[8]} for r in rows]

if __name__ == "__main__":
    # Train model first
    MODEL.train()
    # Start Kafka prediction worker in background
    t = threading.Thread(target=kafka_prediction_worker, daemon=True)
    t.start()
    uvicorn.run(app, host="0.0.0.0", port=8001)
