# 🏥 MedStream v2.0 — Real-Time Patient Monitoring System
### MTech Major Project | Kafka · FastAPI · PostgreSQL · scikit-learn · React · Docker

## 🏗️ Architecture

```
Zookeeper → Kafka ← Producer (30 patients, 4s, ECG + vitals + alerts)
                  ↓
            ML Service (RF+GBT, Kafka consumer, /predict REST)
                  ↓
            FastAPI Backend (WS + REST + PostgreSQL + Redis)
                  ↓
            React Frontend (Dashboard + Patient Detail, Nginx)
```

## 📡 Kafka Topics
| Topic | Content | Rate |
|-------|---------|------|
| patient-metadata | Demographics, conditions, reports | Startup |
| patient-vitals | HR, BP, SpO2, Temp, RR | Every 4s (30 patients) |
| patient-ecg | PQRST ECG batches | Every 4s |
| patient-alerts | Threshold breach events | On event |

## 🗄️ PostgreSQL Tables
`patients` · `vitals_history` · `alerts` · `ml_predictions` · `kafka_offsets` · `audit_log`

## 🧠 ML Models (scikit-learn)
Trained on 8,000 synthetic records on startup:
- **GradientBoostingClassifier** — Overall risk (stable/warning/critical)
- **RandomForestClassifier ×5** — CV, Respiratory, Sepsis, Neuro, Diabetes risk

## 🚀 Run

```bash
tar -xzf patient-monitoring-system-v2.tar.gz
cd patient-streaming
docker-compose up --build
```

| URL | Service |
|-----|---------|
| http://localhost:3000 | Patient Dashboard |
| http://localhost:8000/docs | Backend Swagger |
| http://localhost:8001/docs | ML Service Swagger |
| http://localhost:8080 | Kafka UI |
| localhost:5432 | PostgreSQL (meduser/medpass123) |

Data appears in ~60–90 seconds as Kafka and ML service initialize.

## 📁 Structure
```
patient-streaming/
├── docker-compose.yml
├── database/init/01_schema.sql
├── kafka-producer/        producer.py · Dockerfile
├── ml-service/            ml_service.py · Dockerfile
├── backend/               main.py · Dockerfile
└── frontend/              React app · Dockerfile · nginx.conf
```

## Tech Stack
Kafka · ZooKeeper · FastAPI · scikit-learn · PostgreSQL 16 · Redis · React 18 · Recharts · Canvas API · Nginx · Docker Compose
