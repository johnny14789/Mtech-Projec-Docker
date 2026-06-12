"""
MedStream Kafka Producer  –  30 patients, 4s cycle, PostgreSQL storage
"""
import json, random, time, math, os
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import psycopg2
from psycopg2.extras import Json

KAFKA_BS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DB_CONF  = dict(host=os.getenv("DB_HOST","localhost"), port=int(os.getenv("DB_PORT",5432)),
                dbname=os.getenv("DB_NAME","medstream"),
                user=os.getenv("DB_USER","meduser"), password=os.getenv("DB_PASS","medpass123"))

VITALS_TOPIC   = "patient-vitals"
ECG_TOPIC      = "patient-ecg"
ALERTS_TOPIC   = "patient-alerts"
METADATA_TOPIC = "patient-metadata"

PATIENTS = [
  {"id":"PT001","name":"Arjun Sharma","age":45,"gender":"Male","blood_group":"O+",
   "ward":"ICU","doctor":"Dr. Priya Mehta","risk":"high","admitted":"2026-04-01",
   "conditions":["Hypertension","Type 2 Diabetes"],"medications":["Amlodipine 5mg","Metformin 500mg","Aspirin 75mg"],
   "xray_reports":[{"date":"2026-04-02","type":"Chest X-Ray","findings":"Mild cardiomegaly. No consolidation."},
                   {"date":"2026-04-08","type":"Chest X-Ray","findings":"Slight improvement. Reduced silhouette."}],
   "baseline":{"hr":85,"bp_sys":145,"bp_dia":92,"spo2":96,"temp":98.6,"rr":18}},
  {"id":"PT002","name":"Ravi Kumar","age":58,"gender":"Male","blood_group":"B-",
   "ward":"ICU","doctor":"Dr. Anita Singh","risk":"critical","admitted":"2026-03-28",
   "conditions":["Coronary Artery Disease","Heart Failure","Hypertension"],
   "medications":["Furosemide 40mg","Carvedilol 6.25mg","Enalapril 10mg","Spironolactone 25mg"],
   "xray_reports":[{"date":"2026-03-29","type":"Chest X-Ray","findings":"Cardiomegaly. Pulmonary venous congestion."},
                   {"date":"2026-04-10","type":"Echo","findings":"EF 35%. Dilated LV. Moderate MR."}],
   "baseline":{"hr":92,"bp_sys":155,"bp_dia":98,"spo2":94,"temp":98.8,"rr":22}},
  {"id":"PT003","name":"Mohammed Ali","age":65,"gender":"Male","blood_group":"O-",
   "ward":"ICU","doctor":"Dr. Anita Singh","risk":"critical","admitted":"2026-04-03",
   "conditions":["COPD","Pneumonia","Type 2 Diabetes","CKD Stage 3"],
   "medications":["Tiotropium","Piperacillin-Tazobactam","Insulin Actrapid","Dexamethasone 6mg"],
   "xray_reports":[{"date":"2026-04-03","type":"Chest X-Ray","findings":"RLL consolidation. COPD changes."},
                   {"date":"2026-04-12","type":"CT Chest","findings":"Multifocal consolidation. Bilateral ground glass."}],
   "baseline":{"hr":98,"bp_sys":135,"bp_dia":85,"spo2":91,"temp":101.2,"rr":26}},
  {"id":"PT004","name":"Vijay Nair","age":71,"gender":"Male","blood_group":"A+",
   "ward":"ICU","doctor":"Dr. Priya Mehta","risk":"critical","admitted":"2026-04-05",
   "conditions":["Septic Shock","UTI","CKD Stage 4"],
   "medications":["Norepinephrine","Meropenem 1g","Vancomycin","Hydrocortisone 200mg"],
   "xray_reports":[{"date":"2026-04-05","type":"Chest X-Ray","findings":"Bilateral infiltrates. ARDS pattern."}],
   "baseline":{"hr":118,"bp_sys":88,"bp_dia":52,"spo2":89,"temp":103.1,"rr":30}},
  {"id":"PT005","name":"Sita Devi","age":62,"gender":"Female","blood_group":"AB+",
   "ward":"ICU","doctor":"Dr. Suresh Babu","risk":"critical","admitted":"2026-04-07",
   "conditions":["ARDS","Post-COVID","Mechanical Ventilation"],
   "medications":["Cisatracurium","Propofol","Fentanyl","Remdesivir"],
   "xray_reports":[{"date":"2026-04-07","type":"Chest X-Ray","findings":"Diffuse bilateral opacities. ETT in situ."}],
   "baseline":{"hr":105,"bp_sys":100,"bp_dia":62,"spo2":90,"temp":100.4,"rr":24}},
  {"id":"PT006","name":"Ramesh Iyer","age":54,"gender":"Male","blood_group":"B+",
   "ward":"ICU","doctor":"Dr. Anita Singh","risk":"high","admitted":"2026-04-09",
   "conditions":["Post Cardiac Surgery","AF","Hypertension"],
   "medications":["Amiodarone","Heparin infusion","Metoprolol 25mg","Warfarin 5mg"],
   "xray_reports":[{"date":"2026-04-09","type":"Chest X-Ray","findings":"Post-CABG. Mediastinal drains in situ."}],
   "baseline":{"hr":88,"bp_sys":130,"bp_dia":80,"spo2":95,"temp":99.0,"rr":19}},
  {"id":"PT007","name":"Lakshmi Devi","age":52,"gender":"Female","blood_group":"A-",
   "ward":"Cardiac","doctor":"Dr. Suresh Babu","risk":"high","admitted":"2026-04-08",
   "conditions":["Stroke - Ischemic","Hypertension","Atrial Fibrillation"],
   "medications":["Aspirin 150mg","Clopidogrel 75mg","Atorvastatin 80mg","Amlodipine 10mg"],
   "xray_reports":[{"date":"2026-04-08","type":"CT Brain","findings":"Hypodense area left MCA territory."},
                   {"date":"2026-04-11","type":"MRI Brain","findings":"Established infarct. No haemorrhagic transformation."}],
   "baseline":{"hr":88,"bp_sys":162,"bp_dia":96,"spo2":97,"temp":98.4,"rr":17}},
  {"id":"PT008","name":"Deepak Verma","age":49,"gender":"Male","blood_group":"O+",
   "ward":"Cardiac","doctor":"Dr. Priya Mehta","risk":"high","admitted":"2026-04-06",
   "conditions":["STEMI","Hypertension","Smoking History"],
   "medications":["Dual Antiplatelet","Atorvastatin 80mg","Bisoprolol 5mg","ACEI"],
   "xray_reports":[{"date":"2026-04-06","type":"Echo","findings":"Anterior wall hypokinesia. EF 45%."}],
   "baseline":{"hr":78,"bp_sys":138,"bp_dia":88,"spo2":97,"temp":98.9,"rr":16}},
  {"id":"PT009","name":"Anita Bose","age":66,"gender":"Female","blood_group":"A+",
   "ward":"Cardiac","doctor":"Dr. Anita Singh","risk":"medium","admitted":"2026-04-10",
   "conditions":["Hypertensive Heart Disease","Paroxysmal AF"],
   "medications":["Digoxin 0.25mg","Diltiazem 60mg","Furosemide 20mg"],
   "xray_reports":[{"date":"2026-04-10","type":"Chest X-Ray","findings":"Cardiomegaly. No pulmonary edema."}],
   "baseline":{"hr":82,"bp_sys":148,"bp_dia":90,"spo2":96,"temp":98.2,"rr":17}},
  {"id":"PT010","name":"Sunil Reddy","age":41,"gender":"Male","blood_group":"B+",
   "ward":"Cardiac","doctor":"Dr. Suresh Babu","risk":"medium","admitted":"2026-04-11",
   "conditions":["Pericarditis","Chest Pain"],
   "medications":["Ibuprofen 600mg","Colchicine 0.5mg","Omeprazole 20mg"],
   "xray_reports":[{"date":"2026-04-11","type":"Echo","findings":"Mild pericardial effusion. No tamponade."}],
   "baseline":{"hr":76,"bp_sys":125,"bp_dia":78,"spo2":98,"temp":99.5,"rr":16}},
  {"id":"PT011","name":"Meena Krishnan","age":57,"gender":"Female","blood_group":"O-",
   "ward":"Cardiac","doctor":"Dr. Priya Mehta","risk":"high","admitted":"2026-04-04",
   "conditions":["Valvular HD","Mitral Stenosis","Rheumatic Heart Disease"],
   "medications":["Warfarin 4mg","Digoxin 0.125mg","Spironolactone 25mg"],
   "xray_reports":[{"date":"2026-04-04","type":"Echo","findings":"Severe MS. MVA 0.8 cm2. LA enlargement."}],
   "baseline":{"hr":90,"bp_sys":140,"bp_dia":85,"spo2":95,"temp":98.6,"rr":20}},
  {"id":"PT012","name":"Kavya Reddy","age":32,"gender":"Female","blood_group":"A+",
   "ward":"General","doctor":"Dr. Suresh Babu","risk":"medium","admitted":"2026-04-05",
   "conditions":["Asthma","Allergic Rhinitis"],
   "medications":["Salbutamol Inhaler","Budesonide 200mcg","Cetirizine 10mg"],
   "xray_reports":[{"date":"2026-04-06","type":"Chest X-Ray","findings":"Hyperinflated lungs. No infiltrates."}],
   "baseline":{"hr":72,"bp_sys":118,"bp_dia":76,"spo2":98,"temp":98.2,"rr":16}},
  {"id":"PT013","name":"Sneha Patel","age":27,"gender":"Female","blood_group":"AB+",
   "ward":"General","doctor":"Dr. Priya Mehta","risk":"low","admitted":"2026-04-10",
   "conditions":["Appendicitis - Post Op"],
   "medications":["Cefazolin 1g IV","Metronidazole 500mg","Tramadol 50mg PRN"],
   "xray_reports":[{"date":"2026-04-10","type":"Abdominal X-Ray","findings":"Post-op. No free air. Satisfactory."}],
   "baseline":{"hr":78,"bp_sys":112,"bp_dia":72,"spo2":99,"temp":99.1,"rr":15}},
  {"id":"PT014","name":"Rohit Gupta","age":35,"gender":"Male","blood_group":"O+",
   "ward":"General","doctor":"Dr. Anita Singh","risk":"low","admitted":"2026-04-12",
   "conditions":["Dengue Fever","Thrombocytopenia"],
   "medications":["IV Fluids","Paracetamol 500mg","Vitamin C"],
   "xray_reports":[],"baseline":{"hr":88,"bp_sys":108,"bp_dia":68,"spo2":99,"temp":102.5,"rr":18}},
  {"id":"PT015","name":"Priya Singh","age":29,"gender":"Female","blood_group":"B+",
   "ward":"General","doctor":"Dr. Suresh Babu","risk":"low","admitted":"2026-04-13",
   "conditions":["Typhoid Fever"],
   "medications":["Ceftriaxone 2g IV","Paracetamol 650mg","ORS"],
   "xray_reports":[{"date":"2026-04-13","type":"Chest X-Ray","findings":"No active lung pathology."}],
   "baseline":{"hr":82,"bp_sys":110,"bp_dia":70,"spo2":98,"temp":103.2,"rr":17}},
  {"id":"PT016","name":"Arun Pillai","age":44,"gender":"Male","blood_group":"A-",
   "ward":"General","doctor":"Dr. Priya Mehta","risk":"medium","admitted":"2026-04-08",
   "conditions":["Peptic Ulcer","GERD","H. pylori"],
   "medications":["Pantoprazole 40mg IV","Sucralfate","Amoxicillin 1g","Clarithromycin"],
   "xray_reports":[],"baseline":{"hr":74,"bp_sys":122,"bp_dia":78,"spo2":98,"temp":98.8,"rr":15}},
  {"id":"PT017","name":"Nisha Agarwal","age":38,"gender":"Female","blood_group":"AB-",
   "ward":"General","doctor":"Dr. Anita Singh","risk":"low","admitted":"2026-04-11",
   "conditions":["Iron Deficiency Anemia","Menorrhagia"],
   "medications":["IV Iron Sucrose","Tranexamic Acid","Folic Acid 5mg"],
   "xray_reports":[],"baseline":{"hr":96,"bp_sys":102,"bp_dia":64,"spo2":98,"temp":98.4,"rr":18}},
  {"id":"PT018","name":"Kiran Rao","age":50,"gender":"Male","blood_group":"O+",
   "ward":"General","doctor":"Dr. Suresh Babu","risk":"medium","admitted":"2026-04-09",
   "conditions":["Cholecystitis","Gallstones","Jaundice"],
   "medications":["Piperacillin-Tazobactam","Metronidazole","UDCA","Tramadol"],
   "xray_reports":[{"date":"2026-04-09","type":"Ultrasound Abdomen","findings":"Multiple gallstones. Thickened GB wall."}],
   "baseline":{"hr":80,"bp_sys":126,"bp_dia":80,"spo2":97,"temp":99.8,"rr":16}},
  {"id":"PT019","name":"Shyam Tiwari","age":63,"gender":"Male","blood_group":"B+",
   "ward":"Neurology","doctor":"Dr. Priya Mehta","risk":"high","admitted":"2026-04-02",
   "conditions":["Parkinson's Disease","Dementia","Falls Risk"],
   "medications":["Levodopa/Carbidopa","Donepezil 10mg","Quetiapine 25mg"],
   "xray_reports":[{"date":"2026-04-02","type":"MRI Brain","findings":"Substantia nigra atrophy."}],
   "baseline":{"hr":72,"bp_sys":118,"bp_dia":72,"spo2":97,"temp":98.4,"rr":16}},
  {"id":"PT020","name":"Radha Menon","age":47,"gender":"Female","blood_group":"A+",
   "ward":"Neurology","doctor":"Dr. Suresh Babu","risk":"high","admitted":"2026-04-06",
   "conditions":["Epilepsy","Status Epilepticus History","Migraine"],
   "medications":["Valproate 500mg","Levetiracetam 1g","Lamotrigine 100mg"],
   "xray_reports":[{"date":"2026-04-06","type":"MRI Brain","findings":"No structural lesion. Generalised EEG slowing."}],
   "baseline":{"hr":80,"bp_sys":130,"bp_dia":82,"spo2":97,"temp":98.6,"rr":16}},
  {"id":"PT021","name":"Gopi Krishna","age":55,"gender":"Male","blood_group":"O+",
   "ward":"Neurology","doctor":"Dr. Anita Singh","risk":"medium","admitted":"2026-04-08",
   "conditions":["Guillain-Barré Syndrome","Respiratory Watch"],
   "medications":["IVIG 2g/kg","Physiotherapy","Enoxaparin"],
   "xray_reports":[{"date":"2026-04-08","type":"Chest X-Ray","findings":"Normal. Monitoring for diaphragm weakness."}],
   "baseline":{"hr":78,"bp_sys":120,"bp_dia":76,"spo2":97,"temp":98.5,"rr":17}},
  {"id":"PT022","name":"Usha Naidu","age":68,"gender":"Female","blood_group":"A-",
   "ward":"Neurology","doctor":"Dr. Priya Mehta","risk":"high","admitted":"2026-04-10",
   "conditions":["Haemorrhagic Stroke","Hypertension","Anticoagulant Reversal"],
   "medications":["Labetalol IV","Vitamin K","FFP","Mannitol 20%"],
   "xray_reports":[{"date":"2026-04-10","type":"CT Brain","findings":"Hypertensive haemorrhage right basal ganglia 15ml."}],
   "baseline":{"hr":95,"bp_sys":180,"bp_dia":110,"spo2":95,"temp":99.2,"rr":20}},
  {"id":"PT023","name":"Bala Subramanian","age":72,"gender":"Male","blood_group":"B-",
   "ward":"Orthopaedics","doctor":"Dr. Suresh Babu","risk":"medium","admitted":"2026-04-07",
   "conditions":["Hip Fracture","Post-ORIF","Osteoporosis"],
   "medications":["Enoxaparin 40mg","Calcium+D3","Tramadol","Pantoprazole"],
   "xray_reports":[{"date":"2026-04-07","type":"X-Ray Hip","findings":"Right NOF fracture. Post-ORIF satisfactory."}],
   "baseline":{"hr":75,"bp_sys":128,"bp_dia":78,"spo2":96,"temp":98.6,"rr":16}},
  {"id":"PT024","name":"Indira Saxena","age":58,"gender":"Female","blood_group":"O+",
   "ward":"Orthopaedics","doctor":"Dr. Anita Singh","risk":"low","admitted":"2026-04-11",
   "conditions":["Knee Replacement - Post Op","Rheumatoid Arthritis"],
   "medications":["Enoxaparin","Celecoxib 200mg","Methotrexate hold","Physiotherapy"],
   "xray_reports":[{"date":"2026-04-11","type":"X-Ray Knee","findings":"TKR in situ. Components well-aligned."}],
   "baseline":{"hr":74,"bp_sys":124,"bp_dia":76,"spo2":97,"temp":98.8,"rr":15}},
  {"id":"PT025","name":"Harish Choudhary","age":34,"gender":"Male","blood_group":"A+",
   "ward":"Orthopaedics","doctor":"Dr. Priya Mehta","risk":"low","admitted":"2026-04-12",
   "conditions":["L4-L5 Disc Prolapse","Lumbar Spondylosis"],
   "medications":["Pregabalin 75mg","Diclofenac 75mg","Tizanidine 4mg"],
   "xray_reports":[{"date":"2026-04-12","type":"MRI Lumbar Spine","findings":"L4-L5 disc prolapse. Nerve root compression."}],
   "baseline":{"hr":70,"bp_sys":118,"bp_dia":74,"spo2":99,"temp":98.2,"rr":14}},
  {"id":"PT026","name":"Kamala Deshpande","age":45,"gender":"Female","blood_group":"B+",
   "ward":"Orthopaedics","doctor":"Dr. Suresh Babu","risk":"medium","admitted":"2026-04-09",
   "conditions":["Osteomyelitis","Diabetic Foot","Type 2 Diabetes"],
   "medications":["Clindamycin IV","Ceftriaxone","Insulin","Wound care"],
   "xray_reports":[{"date":"2026-04-09","type":"X-Ray Foot","findings":"Bony destruction 2nd metatarsal. Gas in soft tissue."}],
   "baseline":{"hr":84,"bp_sys":132,"bp_dia":82,"spo2":97,"temp":100.4,"rr":17}},
  {"id":"PT027","name":"Rajesh Khanna","age":55,"gender":"Male","blood_group":"A+",
   "ward":"Oncology","doctor":"Dr. Anita Singh","risk":"high","admitted":"2026-04-01",
   "conditions":["Lung Cancer Stage III","Chemo Cycle 4","Neutropenia"],
   "medications":["Carboplatin","Paclitaxel","GCSF","Ondansetron","Fluconazole"],
   "xray_reports":[{"date":"2026-04-01","type":"CT Chest","findings":"Right hilar mass 4cm. Mediastinal nodes enlarged."},
                   {"date":"2026-04-10","type":"CT Chest","findings":"Partial response. Mass reduced to 2.8cm."}],
   "baseline":{"hr":95,"bp_sys":115,"bp_dia":72,"spo2":94,"temp":100.2,"rr":22}},
  {"id":"PT028","name":"Geeta Mishra","age":48,"gender":"Female","blood_group":"O-",
   "ward":"Oncology","doctor":"Dr. Priya Mehta","risk":"high","admitted":"2026-04-04",
   "conditions":["Breast Cancer","Post Mastectomy","PICC Line"],
   "medications":["Trastuzumab","Pertuzumab","Docetaxel","Ondansetron"],
   "xray_reports":[{"date":"2026-04-04","type":"CT Chest/Abdomen","findings":"Post-mastectomy. No distant metastasis."}],
   "baseline":{"hr":88,"bp_sys":122,"bp_dia":76,"spo2":96,"temp":99.0,"rr":18}},
  {"id":"PT029","name":"Shankar Pillai","age":60,"gender":"Male","blood_group":"B+",
   "ward":"Oncology","doctor":"Dr. Suresh Babu","risk":"critical","admitted":"2026-03-25",
   "conditions":["CML","Blast Crisis","TLS Risk"],
   "medications":["Imatinib 400mg","Hydroxyurea","Allopurinol","Rasburicase"],
   "xray_reports":[{"date":"2026-03-25","type":"CT Chest/Abdomen","findings":"Splenomegaly. Hepatomegaly. Retroperitoneal nodes."}],
   "baseline":{"hr":105,"bp_sys":108,"bp_dia":68,"spo2":93,"temp":101.5,"rr":24}},
  {"id":"PT030","name":"Venkatesan Murugan","age":67,"gender":"Male","blood_group":"A+",
   "ward":"Nephrology","doctor":"Dr. Anita Singh","risk":"high","admitted":"2026-04-02",
   "conditions":["ESRD on Dialysis","Diabetic Nephropathy","Anaemia of CKD"],
   "medications":["EPO Injection","IV Iron","Cinacalcet","Phosphate binder","Heparin HD"],
   "xray_reports":[{"date":"2026-04-02","type":"Fistulagram","findings":"AVF patent. Good flow. No stenosis."}],
   "baseline":{"hr":82,"bp_sys":148,"bp_dia":90,"spo2":95,"temp":98.6,"rr":18}},
]

# ─────────────────────────────────────────────────────────────────────────────

def wait_for_kafka(max_wait=120):
    start = time.time()
    while True:
        try:
            p = KafkaProducer(bootstrap_servers=KAFKA_BS); p.close()
            print("✅ Kafka ready"); return
        except NoBrokersAvailable:
            if time.time()-start > max_wait: raise RuntimeError("Kafka timeout")
            print("⏳ Waiting for Kafka..."); time.sleep(5)

def wait_for_db(max_wait=120):
    start = time.time()
    while True:
        try:
            c = psycopg2.connect(**DB_CONF); c.close()
            print("✅ DB ready"); return
        except Exception as e:
            if time.time()-start > max_wait: raise RuntimeError(f"DB timeout: {e}")
            print(f"⏳ Waiting for DB..."); time.sleep(5)

def seed_patients(conn):
    cur = conn.cursor()
    for p in PATIENTS:
        cur.execute("""
            INSERT INTO patients(id,name,age,gender,blood_group,ward,doctor,risk_level,
                                 admitted,conditions,medications,xray_reports)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(id) DO UPDATE SET
              name=EXCLUDED.name,ward=EXCLUDED.ward,risk_level=EXCLUDED.risk_level,
              conditions=EXCLUDED.conditions,medications=EXCLUDED.medications,
              xray_reports=EXCLUDED.xray_reports,updated_at=NOW()
        """, (p["id"],p["name"],p["age"],p["gender"],p["blood_group"],p["ward"],
              p["doctor"],p["risk"],p["admitted"],
              Json(p["conditions"]),Json(p["medications"]),Json(p["xray_reports"])))
    conn.commit()
    print(f"✅ Seeded {len(PATIENTS)} patients to PostgreSQL")

def save_vitals(conn, pid, vitals, status):
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO vitals_history
              (patient_id,heart_rate,bp_systolic,bp_diastolic,spo2,temperature,respiratory_rate,status)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
        """, (pid, vitals["heart_rate"], vitals["bp_systolic"], vitals["bp_diastolic"],
              vitals["spo2"], vitals["temperature"], vitals["respiratory_rate"], status))
        conn.commit()
    except Exception as e:
        conn.rollback(); print(f"⚠ vitals DB error: {e}")

def save_alert_db(conn, pid, message, severity):
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO alerts(patient_id,message,severity) VALUES(%s,%s,%s)",
                    (pid, message, severity))
        conn.commit()
    except Exception as e:
        conn.rollback()

def ecg_wave(t, hr, noise=0.01):
    period = 60.0 / hr
    tm = math.fmod(t, period) / period
    e  =  0.15 * math.exp(-((tm-.15)**2)/.010)
    e -= 0.05  * math.exp(-((tm-.28)**2)/.003)
    e +=  1.00 * math.exp(-((tm-.32)**2)/.003)
    e -= 0.15  * math.exp(-((tm-.37)**2)/.003)
    e +=  0.25 * math.exp(-((tm-.55)**2)/.020)
    e += random.gauss(0, noise)
    return round(e, 4)

def generate_vitals(patient, tick):
    base = patient["baseline"]
    rf   = {"low":0.4,"medium":0.9,"high":1.6,"critical":2.8}[patient["risk"]]
    hr     = max(40,  min(180, base["hr"]     + random.gauss(0,3*rf)   + 4*math.sin(tick/50)))
    bp_sys = max(70,  min(220, base["bp_sys"] + random.gauss(0,4*rf)))
    bp_dia = max(40,  min(130, base["bp_dia"] + random.gauss(0,3*rf)))
    spo2   = max(80,  min(100, base["spo2"]   + random.gauss(0,0.6*rf)))
    temp   =          base["temp"]  + random.gauss(0, 0.15*rf)
    rr     = max(8,   min(40,  base["rr"]     + random.gauss(0,1.5*rf)))
    status, alerts = "normal", []
    if hr > 120 or hr < 50:
        status = "critical"; alerts.append(f"Heart rate {'elevated' if hr>120 else 'low'}: {hr:.0f} bpm")
    elif hr > 100: status = "warning"
    if spo2 < 90:
        status = "critical"; alerts.append(f"SpO2 critically low: {spo2:.1f}%")
    elif spo2 < 94 and status != "critical": status = "warning"
    if bp_sys > 180:
        status = "critical"; alerts.append(f"Hypertensive crisis: {bp_sys:.0f}/{bp_dia:.0f} mmHg")
    elif bp_sys < 80:
        status = "critical"; alerts.append(f"Hypotension: {bp_sys:.0f} mmHg")
    if temp > 103 and status != "critical": status = "warning"
    if rr > 28    and status != "critical": status = "warning"
    return {
        "patient_id": patient["id"],
        "timestamp": datetime.utcnow().isoformat(),
        "vitals": {"heart_rate":round(hr,1),"bp_systolic":round(bp_sys,1),
                   "bp_diastolic":round(bp_dia,1),"spo2":round(spo2,1),
                   "temperature":round(temp,1),"respiratory_rate":round(rr,1)},
        "status": status, "alerts": alerts
    }

def main():
    wait_for_db(); wait_for_kafka(); time.sleep(3)
    conn = psycopg2.connect(**DB_CONF)
    seed_patients(conn)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all", retries=5,
    )
    for p in PATIENTS:
        meta = {k:v for k,v in p.items() if k != "baseline"}
        producer.send(METADATA_TOPIC, key=p["id"], value=meta)
    producer.flush()
    print(f"✅ Metadata published for {len(PATIENTS)} patients to Kafka")
    ecg_t = {p["id"]: random.uniform(0,5) for p in PATIENTS}
    tick  = 0
    # stagger = 4s / 30 patients ≈ 133ms between each patient per cycle
    stagger = 4.0 / len(PATIENTS)
    print(f"🚀 Streaming {len(PATIENTS)} patients every {stagger*len(PATIENTS):.1f}s cycle…")
    while True:
        for patient in PATIENTS:
            vdata = generate_vitals(patient, tick)
            pid   = patient["id"]
            producer.send(VITALS_TOPIC, key=pid, value=vdata)
            for msg in vdata["alerts"]:
                producer.send(ALERTS_TOPIC, key=pid, value={
                    "patient_id":pid,"patient_name":patient["name"],
                    "ward":patient["ward"],"message":msg,
                    "severity":vdata["status"],"timestamp":vdata["timestamp"]})
                save_alert_db(conn, pid, msg, vdata["status"])
            ecg_batch = []
            for _ in range(20):
                ecg_batch.append({"t":round(ecg_t[pid],3),
                    "v":ecg_wave(ecg_t[pid],vdata["vitals"]["heart_rate"],
                                 noise=0.02 if patient["risk"]=="critical" else 0.008)})
                ecg_t[pid] += 0.02
            producer.send(ECG_TOPIC, key=pid, value={
                "patient_id":pid,"timestamp":vdata["timestamp"],"ecg_data":ecg_batch})
            save_vitals(conn, pid, vdata["vitals"], vdata["status"])
            time.sleep(stagger)
        producer.flush(); tick += 1
        if tick % 15 == 0:
            print(f"📡 Tick {tick} | {datetime.utcnow().strftime('%H:%M:%S')} UTC")

if __name__ == "__main__":
    main()
