import React, { useState, useEffect, useRef, useCallback } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import {
  LineChart, Line, AreaChart, Area,
  XAxis, YAxis, CartesianGrid, Tooltip,
  ResponsiveContainer, BarChart, Bar, Cell
} from 'recharts';
import './PatientDetail.css';

const API = process.env.REACT_APP_API_URL || '';
const WS  = process.env.REACT_APP_WS_URL  || '';

const RISK_COLORS   = { critical:'#ff2d55', high:'#ff9500', medium:'#ffd60a', low:'#30d158' };
const STATUS_COLORS = { critical:'#ff2d55', warning:'#ff9500', normal:'#30d158', unknown:'#636366' };
const CAT_COLORS    = { critical:'#ff2d55', warning:'#ff9500', stable:'#30d158' };

/* ─── Live ECG Canvas ──────────────────────────────────────────────────────── */
function ECGCanvas({ data, heartRate, status }) {
  const canvasRef = useRef(null);
  const bufferRef = useRef([]);
  const animRef   = useRef(null);

  useEffect(() => {
    if (data?.length) bufferRef.current.push(...data);
  }, [data]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    const W = canvas.width, H = canvas.height;
    const color = STATUS_COLORS[status] || '#00e5ff';
    const pts = [];
    const MAX = 600;

    const draw = () => {
      const chunk = bufferRef.current.splice(0, 4);
      chunk.forEach(pt => { pts.push(pt.v); if (pts.length > MAX) pts.shift(); });

      ctx.fillStyle = 'rgba(5,10,14,0.32)';
      ctx.fillRect(0, 0, W, H);

      ctx.strokeStyle = 'rgba(0,229,255,0.055)';
      ctx.lineWidth = 0.5;
      for (let x = 0; x < W; x += 40) { ctx.beginPath(); ctx.moveTo(x,0); ctx.lineTo(x,H); ctx.stroke(); }
      for (let y = 0; y < H; y += 28) { ctx.beginPath(); ctx.moveTo(0,y); ctx.lineTo(W,y); ctx.stroke(); }

      if (pts.length > 2) {
        const mid = H / 2, scale = H * 0.38;
        ctx.beginPath();
        ctx.lineWidth = 2.2;
        ctx.strokeStyle = color;
        ctx.shadowBlur = 7;
        ctx.shadowColor = color;
        pts.forEach((v, i) => {
          const x = (i / MAX) * W, y = mid - v * scale;
          i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
        });
        ctx.stroke();
        ctx.shadowBlur = 0;

        // scan-head glow
        const hx = (pts.length / MAX) * W;
        const hy = mid - pts[pts.length - 1] * scale;
        const g = ctx.createRadialGradient(hx, hy, 0, hx, hy, 12);
        g.addColorStop(0, color);
        g.addColorStop(1, 'transparent');
        ctx.fillStyle = g;
        ctx.beginPath();
        ctx.arc(hx, hy, 5, 0, Math.PI * 2);
        ctx.fill();
      }
      animRef.current = requestAnimationFrame(draw);
    };
    animRef.current = requestAnimationFrame(draw);
    return () => cancelAnimationFrame(animRef.current);
  }, [status]);

  return (
    <div className="ecg-wrap">
      <div className="ecg-hdr">
        <span className="ecg-title">LIVE ECG — REAL-TIME STREAM</span>
        <span className="ecg-bpm" style={{ color: STATUS_COLORS[status] || '#30d158' }}>
          {heartRate?.toFixed(0) || '--'} <span>BPM</span>
        </span>
      </div>
      <canvas ref={canvasRef} width={900} height={180} className="ecg-canvas" />
    </div>
  );
}

/* ─── Vitals Trend Charts ──────────────────────────────────────────────────── */
function VitalsTrend({ history }) {
  const data = history.slice(-40).map((h, i) => ({
    i,
    hr:   h.vitals?.heart_rate,
    spo2: h.vitals?.spo2,
    bp:   h.vitals?.bp_systolic,
    rr:   h.vitals?.respiratory_rate,
    temp: h.vitals?.temperature,
  }));

  const charts = [
    { key:'hr',   label:'Heart Rate (bpm)',         color:'#ff4d6d', domain:['auto','auto'] },
    { key:'spo2', label:'SpO₂ (%)',                  color:'#00ffa3', domain:[85, 100] },
    { key:'bp',   label:'BP Systolic (mmHg)',        color:'#ffd60a', domain:['auto','auto'] },
    { key:'rr',   label:'Respiratory Rate (/min)',   color:'#00e5ff', domain:['auto','auto'] },
  ];

  return (
    <div className="trend-card">
      <div className="sec-title"><span className="si">📈</span> VITALS TREND · LAST {data.length} READINGS · LIVE DB</div>
      <div className="trend-grid">
        {charts.map(({ key, label, color, domain }) => (
          <div key={key} className="mini-chart">
            <div className="mc-label">{label}</div>
            <ResponsiveContainer width="100%" height={110}>
              <AreaChart data={data} margin={{ top: 4, right: 4, left: -20, bottom: 0 }}>
                <defs>
                  <linearGradient id={`g-${key}`} x1="0" y1="0" x2="0" y2="1">
                    <stop offset="5%"  stopColor={color} stopOpacity={0.35} />
                    <stop offset="95%" stopColor={color} stopOpacity={0}    />
                  </linearGradient>
                </defs>
                <CartesianGrid stroke="rgba(0,229,255,0.04)" />
                <XAxis dataKey="i" hide />
                <YAxis domain={domain} tick={{ fill:'#3d6e85', fontSize:9 }} width={28} />
                <Tooltip
                  contentStyle={{ background:'#0d1b2a', border:'1px solid #1a3048', borderRadius:8, fontSize:11 }}
                  itemStyle={{ color }}
                  labelStyle={{ color:'#7db5cc' }}
                />
                <Area type="monotone" dataKey={key} stroke={color} strokeWidth={2}
                      fill={`url(#g-${key})`} dot={false} />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        ))}
      </div>
    </div>
  );
}

/* ─── ML Prediction Card ───────────────────────────────────────────────────── */
function PredictionCard({ prediction }) {
  if (!prediction?.predictions) return null;
  const cc = CAT_COLORS;
  return (
    <div className="pred-card">
      <div className="sec-title">
        <span className="si">🧠</span> AI DISEASE RISK PREDICTION
        <span className="ai-badge">scikit-learn · {prediction.model_version}</span>
      </div>
      <div className="pred-top">
        <svg viewBox="0 0 80 80" width="76" height="76" style={{ flexShrink:0 }}>
          <circle cx="40" cy="40" r="34" fill="none" stroke="#1a3048" strokeWidth="8"/>
          <circle cx="40" cy="40" r="34" fill="none"
            stroke={cc[prediction.overall_category] || '#00e5ff'}
            strokeWidth="8"
            strokeDasharray={`${prediction.overall_risk_score * 2.14} 214`}
            strokeLinecap="round"
            transform="rotate(-90 40 40)"
            style={{ transition:'stroke-dasharray 1.2s ease' }}
          />
          <text x="40" y="38" textAnchor="middle"
            fill={cc[prediction.overall_category] || '#00e5ff'}
            fontSize="17" fontFamily="Space Mono" fontWeight="700">
            {prediction.overall_risk_score}
          </text>
          <text x="40" y="52" textAnchor="middle" fill="#7db5cc" fontSize="8" fontFamily="Space Mono">RISK</text>
        </svg>
        <div>
          <div className="pred-cat" style={{ color: cc[prediction.overall_category] }}>
            {prediction.overall_category?.toUpperCase()}
          </div>
          <div className="pred-meta">Model: {prediction.model_version}</div>
          <div className="pred-meta">RandomForest + GradientBoosting</div>
          <div className="pred-meta" style={{ color:'#3d6e85', marginTop:2 }}>
            {prediction.computed_at ? new Date(prediction.computed_at).toLocaleTimeString() : ''}
          </div>
        </div>
      </div>

      <div className="pred-list">
        {prediction.predictions.map((p, i) => (
          <div key={i} className="pred-item">
            <div className="pred-row">
              <span className="pred-name">{p.disease}</span>
              <span className="pred-score" style={{ color: p.color || cc[p.category] }}>{p.risk_score}%</span>
            </div>
            <div className="pred-bar-bg">
              <div className="pred-bar-fill"
                style={{ width:`${p.risk_score}%`, background: p.color || cc[p.category] }} />
            </div>
            <div className="pred-inds">
              {(p.indicators || []).map((ind, j) => (
                <span key={j} className="ind-tag">{ind}</span>
              ))}
            </div>
            <div className="pred-rec">💊 {p.recommendation}</div>
          </div>
        ))}
      </div>
    </div>
  );
}

/* ─── ML Prediction History (from PostgreSQL) ──────────────────────────────── */
function PredictionHistory({ patientId }) {
  const [history, setHistory] = useState([]);

  useEffect(() => {
    fetch(`${API}/api/patients/${patientId}/vitals-history?hours=2`)
      .then(r => r.json())
      .then(data => {
        if (Array.isArray(data)) {
          const mapped = data.slice(0, 30).reverse().map((r, i) => ({
            i,
            hr:   Number(r.heart_rate || 0),
            spo2: Number(r.spo2 || 0),
            bp:   Number(r.bp_systolic || 0),
            temp: Number(r.temperature || 0),
            rr:   Number(r.respiratory_rate || 0),
            status: r.status,
            time: r.recorded_at ? new Date(r.recorded_at).toLocaleTimeString() : '',
          }));
          setHistory(mapped);
        }
      })
      .catch(() => {});

    const iv = setInterval(() => {
      fetch(`${API}/api/patients/${patientId}/vitals-history?hours=2`)
        .then(r => r.json())
        .then(data => {
          if (Array.isArray(data)) {
            const mapped = data.slice(0, 30).reverse().map((r, i) => ({
              i, hr:Number(r.heart_rate||0), spo2:Number(r.spo2||0),
              bp:Number(r.bp_systolic||0), temp:Number(r.temperature||0),
              rr:Number(r.respiratory_rate||0), status:r.status,
              time: r.recorded_at ? new Date(r.recorded_at).toLocaleTimeString() : '',
            }));
            setHistory(mapped);
          }
        })
        .catch(() => {});
    }, 8000);
    return () => clearInterval(iv);
  }, [patientId]);

  if (!history.length) return null;

  const statusColors = { critical:'#ff2d55', warning:'#ff9500', normal:'#30d158', unknown:'#636366' };

  return (
    <div className="ph-card">
      <div className="sec-title">
        <span className="si">🗄</span> POSTGRESQL VITALS HISTORY · LAST {history.length} RECORDS
      </div>
      <div style={{ width:'100%', height:140 }}>
        <ResponsiveContainer>
          <BarChart data={history} margin={{ top:4, right:4, left:-20, bottom:0 }}>
            <CartesianGrid stroke="rgba(0,229,255,0.04)" />
            <XAxis dataKey="time" tick={{ fill:'#3d6e85', fontSize:8 }} interval={4} />
            <YAxis domain={[60, 120]} tick={{ fill:'#3d6e85', fontSize:9 }} width={28} />
            <Tooltip
              contentStyle={{ background:'#0d1b2a', border:'1px solid #1a3048', borderRadius:8, fontSize:11 }}
              labelStyle={{ color:'#7db5cc' }}
            />
            <Bar dataKey="hr" name="Heart Rate">
              {history.map((entry, i) => (
                <Cell key={i} fill={statusColors[entry.status] || '#3d6e85'} opacity={0.8} />
              ))}
            </Bar>
          </BarChart>
        </ResponsiveContainer>
      </div>
      <div className="ph-legend">
        <span className="ph-dot" style={{ background:'#30d158' }}></span>Stable
        <span className="ph-dot" style={{ background:'#ff9500', marginLeft:12 }}></span>Warning
        <span className="ph-dot" style={{ background:'#ff2d55', marginLeft:12 }}></span>Critical
        <span className="ph-label">· Heart Rate colored by patient status from DB</span>
      </div>
    </div>
  );
}

/* ─── DB Alerts from PostgreSQL ────────────────────────────────────────────── */
function AlertHistory({ patientId }) {
  const [alerts, setAlerts] = useState([]);
  useEffect(() => {
    fetch(`${API}/api/patients/${patientId}/alerts?limit=10`)
      .then(r => r.json())
      .then(data => { if (Array.isArray(data)) setAlerts(data); })
      .catch(() => {});
  }, [patientId]);

  if (!alerts.length) return null;
  const sevColor = { critical:'#ff2d55', warning:'#ff9500', normal:'#30d158' };

  return (
    <div className="alerts-card">
      <div className="sec-title"><span className="si">🚨</span> ALERT HISTORY · POSTGRESQL</div>
      <div className="alert-list">
        {alerts.map((a, i) => (
          <div key={i} className="alert-item">
            <span className="alert-sev-dot" style={{ background: sevColor[a.severity] || '#636366' }} />
            <span className="alert-msg-text">{a.message}</span>
            <span className="alert-ts">{a.triggered_at ? new Date(a.triggered_at).toLocaleString() : ''}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

/* ─── X-Ray Reports ────────────────────────────────────────────────────────── */
function XRayCard({ reports }) {
  const [sel, setSel] = useState(0);
  if (!reports?.length) return null;
  return (
    <div className="xray-card">
      <div className="sec-title"><span className="si">🩻</span> IMAGING & REPORTS</div>
      <div className="xray-tabs">
        {reports.map((r, i) => (
          <button key={i} className={`xt${sel===i?' xta':''}`} onClick={() => setSel(i)}>
            {r.type} · {r.date}
          </button>
        ))}
      </div>
      <div className="xray-body">
        <div className="xray-ph">
          <div className="xray-ico">🩻</div>
          <div className="xray-type">{reports[sel].type}</div>
          <div className="xray-date">{reports[sel].date}</div>
        </div>
        <div className="xray-finds">
          <div className="xf-lbl">RADIOLOGIST FINDINGS</div>
          <div className="xf-txt">{reports[sel].findings}</div>
        </div>
      </div>
    </div>
  );
}

/* ─── Main Page ────────────────────────────────────────────────────────────── */
export default function PatientDetail() {
  const { id }       = useParams();
  const navigate     = useNavigate();
  const [patient, setPatient]   = useState(null);
  const [ecgData, setEcgData]   = useState([]);
  const [loading, setLoading]   = useState(true);
  const wsRef = useRef(null);

  const fetchPatient = useCallback(() => {
    fetch(`${API}/api/patients/${id}`)
      .then(r => r.json())
      .then(data => { setPatient(data); setLoading(false); })
      .catch(() => setLoading(false));
  }, [id]);

  useEffect(() => {
    fetchPatient();
    const iv = setInterval(fetchPatient, 4000);
    return () => clearInterval(iv);
  }, [fetchPatient]);

  useEffect(() => {
    const url = `${WS || 'ws://localhost:8000'}/ws/patient/${id}/ecg`;
    const connect = () => {
      const ws = new WebSocket(url);
      wsRef.current = ws;
      ws.onmessage = e => {
        const msg = JSON.parse(e.data);
        if (msg.type === 'ecg' || msg.type === 'ecg_buffer') setEcgData(msg.data);
      };
      ws.onclose = () => setTimeout(connect, 3000);
      ws.onerror = () => ws.close();
    };
    connect();
    return () => wsRef.current?.close();
  }, [id]);

  if (loading) return (
    <div className="pd-loading">
      <div className="pd-spinner">✚</div>
      <div>Loading patient data…</div>
    </div>
  );
  if (!patient || patient.error) return (
    <div className="pd-loading">
      <div>Patient not found</div>
      <button className="bbtn" onClick={() => navigate('/')}>← Back to Dashboard</button>
    </div>
  );

  const v  = patient.current_vitals || {};
  const sc = STATUS_COLORS[patient.status] || '#636366';
  const rc = RISK_COLORS[patient.risk] || '#888';

  return (
    <div className="pd-page">
      <div className="bg-grid" />

      {/* Top bar */}
      <div className="pd-topbar">
        <button className="bbtn" onClick={() => navigate('/')}>← DASHBOARD</button>
        <div className="pd-bread">{patient.ward} › {patient.id} › {patient.name}</div>
        <div className="pd-stat-pill" style={{ borderColor:sc, color:sc }}>
          <span className="pdot" style={{ background:sc }} />
          {patient.status?.toUpperCase()}
        </div>
      </div>

      <div className="pd-cols">
        {/* ── LEFT ── */}
        <div className="pd-left">

          {/* Info */}
          <div className="pd-card">
            <div className="info-row">
              <div className="avatar">{patient.gender==='Female'?'👩':'👨'}</div>
              <div>
                <div className="pd-name">{patient.name}</div>
                <div className="pd-meta">{patient.age} yrs · {patient.gender}
                  <span className="blood-pill">{patient.blood_group}</span>
                </div>
                <div className="pd-meta">🏥 {patient.ward} · 👨‍⚕️ {patient.doctor}</div>
                <div className="pd-meta">📅 Admitted: {patient.admitted}
                  <span className="risk-pill" style={{ borderColor:rc, color:rc }}>
                    {patient.risk?.toUpperCase()} RISK
                  </span>
                </div>
              </div>
            </div>
          </div>

          {/* Current Vitals */}
          <div className="pd-card">
            <div className="sec-title"><span className="si">💓</span> CURRENT VITALS · LIVE</div>
            <div className="vbig-grid">
              {[
                { ico:'💗', label:'HEART RATE',      val: v.heart_rate?.toFixed(0),  unit:' bpm',  alert: v.heart_rate>120||v.heart_rate<50 },
                { ico:'🩸', label:'BLOOD PRESSURE',  val: v.bp_systolic?`${v.bp_systolic}/${v.bp_diastolic}`:null, unit:' mmHg', alert: v.bp_systolic>180 },
                { ico:'🫁', label:'SPO₂',             val: v.spo2?.toFixed(1),        unit:'%',     alert: v.spo2<92 },
                { ico:'🌡️', label:'TEMPERATURE',      val: v.temperature?.toFixed(1), unit:'°F',    alert: v.temperature>102 },
                { ico:'🌬️', label:'RESP. RATE',       val: v.respiratory_rate?.toFixed(0), unit:'/min', alert: v.respiratory_rate>28 },
                { ico:'🏷️', label:'PATIENT ID',       val: patient.id,                unit:'',      alert: false },
              ].map((vital, i) => (
                <div key={i} className={`vbig${vital.alert?' vbig-alert':''}`}>
                  <div className="vbig-ico">{vital.ico}</div>
                  <div className="vbig-val">{vital.val ?? '—'}<span className="vbig-unit">{vital.unit}</span></div>
                  <div className="vbig-lbl">{vital.label}</div>
                </div>
              ))}
            </div>
          </div>

          {/* Conditions + Meds */}
          <div className="pd-card">
            <div className="sec-title"><span className="si">📋</span> MEDICAL CONDITIONS</div>
            <div className="cond-list">
              {(patient.conditions || []).map((c, i) => (
                <div key={i} className="cond-item"><span className="cond-dot"/>{c}</div>
              ))}
            </div>
            <div className="sec-title" style={{ marginTop:16 }}><span className="si">💊</span> CURRENT MEDICATIONS</div>
            <div className="med-list">
              {(patient.medications || []).map((m, i) => (
                <span key={i} className="med-tag">{m}</span>
              ))}
            </div>
          </div>

          {/* Alert History from DB */}
          <AlertHistory patientId={id} />

        </div>

        {/* ── RIGHT ── */}
        <div className="pd-right">

          {/* Live ECG */}
          <ECGCanvas data={ecgData} heartRate={v.heart_rate} status={patient.status} />

          {/* Vitals Trend */}
          {patient.vitals_history?.length > 3 &&
            <VitalsTrend history={patient.vitals_history} />}

          {/* PostgreSQL vitals history chart */}
          <PredictionHistory patientId={id} />

          {/* ML Prediction */}
          <PredictionCard prediction={patient.prediction} />

          {/* X-Ray */}
          <XRayCard reports={patient.xray_reports} />

        </div>
      </div>
    </div>
  );
}
