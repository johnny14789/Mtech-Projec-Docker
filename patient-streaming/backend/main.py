"""
MedStream Backend  –  FastAPI + Kafka + PostgreSQL + ML Service
"""
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import asyncio, json, os, threading, time
from collections import deque
from datetime import datetime
import psycopg2, psycopg2.extras
import httpx
import redis.asyncio as aioredis
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

KAFKA_BS     = os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")
REDIS_URL    = os.getenv("REDIS_URL","redis://localhost:6379")
ML_SVC_URL   = os.getenv("ML_SERVICE_URL","http://ml-service:8001")
DB_CONF      = dict(host=os.getenv("DB_HOST","localhost"), port=int(os.getenv("DB_PORT",5432)),
                    dbname=os.getenv("DB_NAME","medstream"),
                    user=os.getenv("DB_USER","meduser"), password=os.getenv("DB_PASS","medpass123"))

# ─── In-memory caches (fast path for WS) ─────────────────────────────────────
patient_metadata: dict = {}
latest_vitals:    dict = {}
ecg_buffers:      dict = {}
vitals_history:   dict = {}
alerts_log:       list = []

# ─── WebSocket Manager ────────────────────────────────────────────────────────
class WSManager:
    def __init__(self):
        self.dashboard: list[WebSocket] = []
        self.ecg: dict[str, list[WebSocket]] = {}

    async def add_dash(self, ws): await ws.accept(); self.dashboard.append(ws)
    async def add_ecg(self, ws, pid): await ws.accept(); self.ecg.setdefault(pid,[]).append(ws)

    def rm_dash(self, ws):
        if ws in self.dashboard: self.dashboard.remove(ws)
    def rm_ecg(self, ws, pid):
        lst = self.ecg.get(pid,[])
        if ws in lst: lst.remove(ws)

    async def push_dash(self, data):
        dead = []
        for ws in self.dashboard:
            try: await ws.send_json(data)
            except: dead.append(ws)
        for ws in dead: self.rm_dash(ws)

    async def push_ecg(self, pid, data):
        dead = []
        for ws in self.ecg.get(pid,[]):
            try: await ws.send_json(data)
            except: dead.append(ws)
        for ws in dead: self.rm_ecg(ws, pid)

ws_mgr = WSManager()
loop_ref = None

# ─── DB helpers ──────────────────────────────────────────────────────────────
def get_db():
    return psycopg2.connect(**DB_CONF, cursor_factory=psycopg2.extras.RealDictCursor)

def wait_for_db(max_wait=120):
    start = time.time()
    while True:
        try:
            c = psycopg2.connect(**DB_CONF); c.close(); return
        except:
            if time.time()-start > max_wait: return
            time.sleep(5)

# ─── ML prediction (calls ml-service) ────────────────────────────────────────
async def get_ml_prediction(vitals: dict, patient: dict) -> dict:
    try:
        payload = {**vitals, "age": patient.get("age",50),
                   "conditions": patient.get("conditions",[])}
        async with httpx.AsyncClient(timeout=3.0) as client:
            r = await client.post(f"{ML_SVC_URL}/predict", json=payload)
            if r.status_code == 200:
                return r.json()
    except Exception as e:
        pass
    return {}

# ─── Kafka Consumer thread ────────────────────────────────────────────────────
def kafka_thread():
    global loop_ref
    while True:
        try:
            consumer = KafkaConsumer(
                "patient-vitals","patient-metadata","patient-ecg","patient-alerts",
                bootstrap_servers=KAFKA_BS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="backend-v2",
            )
            break
        except NoBrokersAvailable:
            print("⏳ Backend waiting for Kafka..."); time.sleep(5)

    print("✅ Kafka consumer connected")
    for msg in consumer:
        topic, val = msg.topic, msg.value
        if topic == "patient-metadata":
            pid = val["id"]
            patient_metadata[pid] = val
            ecg_buffers.setdefault(pid, deque(maxlen=600))
            vitals_history.setdefault(pid, deque(maxlen=120))

        elif topic == "patient-vitals":
            pid = val["patient_id"]
            latest_vitals[pid] = val
            vitals_history.setdefault(pid, deque(maxlen=120))
            vitals_history[pid].append(val)
            if loop_ref:
                meta = patient_metadata.get(pid, {})
                payload = {"type":"vitals_update","data":{
                    "patient_id": pid,
                    "patient_name": meta.get("name", pid),
                    "ward": meta.get("ward",""),
                    "risk": meta.get("risk",""),
                    "vitals": val["vitals"],
                    "status": val["status"],
                    "timestamp": val["timestamp"],
                }}
                asyncio.run_coroutine_threadsafe(ws_mgr.push_dash(payload), loop_ref)

        elif topic == "patient-ecg":
            pid = val["patient_id"]
            ecg_buffers.setdefault(pid, deque(maxlen=600))
            ecg_buffers[pid].extend(val["ecg_data"])
            if loop_ref:
                asyncio.run_coroutine_threadsafe(
                    ws_mgr.push_ecg(pid, {"type":"ecg","data":val["ecg_data"]}), loop_ref)

        elif topic == "patient-alerts":
            alerts_log.append(val)
            if len(alerts_log) > 300: alerts_log.pop(0)
            if loop_ref:
                asyncio.run_coroutine_threadsafe(
                    ws_mgr.push_dash({"type":"alert","data":val}), loop_ref)

# ─── App Lifecycle ────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app):
    global loop_ref
    wait_for_db()
    # Preload metadata from DB
    try:
        conn = get_db()
        cur  = conn.cursor()
        cur.execute("SELECT * FROM patients")
        for row in cur.fetchall():
            d = dict(row)
            pid = d["id"]
            patient_metadata[pid] = {
                "id": pid, "name":d["name"], "age":d["age"], "gender":d["gender"],
                "blood_group":d["blood_group"], "ward":d["ward"], "doctor":d["doctor"],
                "risk":d["risk_level"], "admitted":str(d.get("admitted","")),
                "conditions":d["conditions"] or [], "medications":d["medications"] or [],
                "xray_reports":d["xray_reports"] or [],
            }
            ecg_buffers[pid] = deque(maxlen=600)
            vitals_history[pid] = deque(maxlen=120)
        # Load last known vitals
        cur.execute("""
            SELECT DISTINCT ON (patient_id) patient_id,heart_rate,bp_systolic,
              bp_diastolic,spo2,temperature,respiratory_rate,status,recorded_at
            FROM vitals_history ORDER BY patient_id, recorded_at DESC
        """)
        for row in cur.fetchall():
            d = dict(row)
            pid = d["patient_id"]
            latest_vitals[pid] = {
                "patient_id": pid, "timestamp": str(d["recorded_at"]),
                "vitals": {"heart_rate":float(d["heart_rate"] or 0),
                           "bp_systolic":float(d["bp_systolic"] or 0),
                           "bp_diastolic":float(d["bp_diastolic"] or 0),
                           "spo2":float(d["spo2"] or 0),
                           "temperature":float(d["temperature"] or 0),
                           "respiratory_rate":float(d["respiratory_rate"] or 0)},
                "status": d["status"] or "unknown",
            }
        conn.close()
        print(f"✅ Preloaded {len(patient_metadata)} patients from DB")
    except Exception as e:
        print(f"⚠ DB preload: {e}")

    loop_ref = asyncio.get_event_loop()
    t = threading.Thread(target=kafka_thread, daemon=True)
    t.start()
    yield

app = FastAPI(title="MedStream API v2", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ─── REST API ─────────────────────────────────────────────────────────────────
@app.get("/api/patients")
async def list_patients(ward: str = Query(None), risk: str = Query(None),
                        status: str = Query(None), search: str = Query(None)):
    result = []
    for pid, meta in patient_metadata.items():
        v = latest_vitals.get(pid, {})
        item = {**meta,
                "current_vitals": v.get("vitals",{}),
                "status": v.get("status","unknown"),
                "last_updated": v.get("timestamp","")}
        if ward   and item.get("ward","").lower() != ward.lower(): continue
        if risk   and item.get("risk","").lower() != risk.lower(): continue
        if status and item.get("status","").lower() != status.lower(): continue
        if search:
            q = search.lower()
            if q not in item["name"].lower() and q not in pid.lower(): continue
        result.append(item)
    result.sort(key=lambda x: {"critical":0,"warning":1,"normal":2,"unknown":3}.get(x["status"],3))
    return result

@app.get("/api/patients/{pid}")
async def get_patient(pid: str):
    meta = patient_metadata.get(pid)
    if not meta: return {"error":"not found"}
    v      = latest_vitals.get(pid,{})
    hist   = list(vitals_history.get(pid,[]))
    pred   = await get_ml_prediction(v.get("vitals",{}), meta) if v else {}
    # Fetch prediction history from DB
    db_preds = []
    try:
        conn = get_db(); cur = conn.cursor()
        cur.execute("""
            SELECT predicted_at,overall_risk,overall_category,cv_risk,resp_risk,
                   sepsis_risk,neuro_risk,diabetes_risk
            FROM ml_predictions WHERE patient_id=%s
            ORDER BY predicted_at DESC LIMIT 10
        """, (pid,))
        db_preds = [dict(r) for r in cur.fetchall()]
        conn.close()
    except: pass
    return {**meta,
            "current_vitals": v.get("vitals",{}),
            "status": v.get("status","unknown"),
            "vitals_history": hist[-60:],
            "prediction": pred,
            "prediction_history": db_preds}

@app.get("/api/patients/{pid}/vitals-history")
async def vitals_history_db(pid: str, hours: int = 24):
    try:
        conn = get_db(); cur = conn.cursor()
        cur.execute("""
            SELECT recorded_at,heart_rate,bp_systolic,bp_diastolic,spo2,temperature,
                   respiratory_rate,status
            FROM vitals_history WHERE patient_id=%s
              AND recorded_at > NOW() - INTERVAL '%s hours'
            ORDER BY recorded_at DESC LIMIT 500
        """, (pid, hours))
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        return rows
    except Exception as e:
        return {"error": str(e)}

@app.get("/api/patients/{pid}/alerts")
async def patient_alerts(pid: str, limit: int = 50):
    try:
        conn = get_db(); cur = conn.cursor()
        cur.execute("""
            SELECT triggered_at,message,severity,acknowledged
            FROM alerts WHERE patient_id=%s
            ORDER BY triggered_at DESC LIMIT %s
        """, (pid, limit))
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        return rows
    except Exception as e:
        return {"error": str(e)}

@app.get("/api/alerts")
async def all_alerts(limit: int = 100):
    return alerts_log[-limit:]

@app.get("/api/stats")
async def stats():
    vals = list(latest_vitals.values())
    return {
        "total": len(patient_metadata),
        "critical": sum(1 for v in vals if v.get("status")=="critical"),
        "warning":  sum(1 for v in vals if v.get("status")=="warning"),
        "normal":   sum(1 for v in vals if v.get("status")=="normal"),
        "wards":    list({m.get("ward") for m in patient_metadata.values()}),
    }

@app.get("/api/db/summary")
async def db_summary():
    try:
        conn = get_db(); cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM patients")
        npt = cur.fetchone()["count"]
        cur.execute("SELECT COUNT(*) FROM vitals_history")
        nvt = cur.fetchone()["count"]
        cur.execute("SELECT COUNT(*) FROM alerts")
        nal = cur.fetchone()["count"]
        cur.execute("SELECT COUNT(*) FROM ml_predictions")
        nml = cur.fetchone()["count"]
        conn.close()
        return {"patients":npt,"vitals_records":nvt,"alerts":nal,"ml_predictions":nml}
    except Exception as e:
        return {"error": str(e)}

@app.get("/health")
async def health():
    return {"status":"ok","patients":len(patient_metadata),"version":"2.0"}

# ─── WebSockets ───────────────────────────────────────────────────────────────
@app.websocket("/ws/dashboard")
async def ws_dashboard(ws: WebSocket):
    await ws_mgr.add_dash(ws)
    # send current snapshot
    snapshot = []
    for pid, meta in patient_metadata.items():
        v = latest_vitals.get(pid,{})
        snapshot.append({"patient_id":pid,"patient_name":meta.get("name",pid),
                         "ward":meta.get("ward",""),"risk":meta.get("risk",""),
                         "vitals":v.get("vitals",{}),"status":v.get("status","unknown"),
                         "timestamp":v.get("timestamp",""),
                         "conditions":meta.get("conditions",[]),"age":meta.get("age"),
                         "gender":meta.get("gender",""),"doctor":meta.get("doctor",""),
                         "blood_group":meta.get("blood_group",""),})
    await ws.send_json({"type":"snapshot","data":snapshot})
    try:
        while True:
            await asyncio.sleep(30)
            await ws.send_json({"type":"ping"})
    except WebSocketDisconnect:
        ws_mgr.rm_dash(ws)

@app.websocket("/ws/patient/{pid}/ecg")
async def ws_ecg(ws: WebSocket, pid: str):
    await ws_mgr.add_ecg(ws, pid)
    if pid in ecg_buffers:
        await ws.send_json({"type":"ecg_buffer","data":list(ecg_buffers[pid])[-200:]})
    try:
        while True:
            await asyncio.sleep(30)
            await ws.send_json({"type":"ping"})
    except WebSocketDisconnect:
        ws_mgr.rm_ecg(ws, pid)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
