import React, { useState, useEffect, useRef, useCallback } from 'react';
import { useNavigate } from 'react-router-dom';
import './Dashboard.css';

const API = process.env.REACT_APP_API_URL || '';
const WS  = process.env.REACT_APP_WS_URL  || '';

const SC = {
  critical: { color:'#ff2d55', label:'CRITICAL' },
  warning:  { color:'#ff9500', label:'WARNING'  },
  normal:   { color:'#30d158', label:'STABLE'   },
  unknown:  { color:'#636366', label:'UNKNOWN'  },
};
const RC = { critical:'#ff2d55', high:'#ff9500', medium:'#ffd60a', low:'#30d158' };

function VBadge({ label, value, unit, alert }) {
  return (
    <div className={`vb${alert?' vb-alert':''}`}>
      <span className="vb-lbl">{label}</span>
      <span className="vb-val">{value??'—'}<span className="vb-unit">{unit}</span></span>
    </div>
  );
}

function PatientCard({ patient, onClick }) {
  const sc = SC[patient.status] || SC.unknown;
  const v  = patient.current_vitals || {};
  const [flash, setFlash] = useState(false);
  const prevHr = useRef(v.heart_rate);

  useEffect(() => {
    if (v.heart_rate !== prevHr.current) {
      prevHr.current = v.heart_rate;
      setFlash(true);
      const t = setTimeout(() => setFlash(false), 500);
      return () => clearTimeout(t);
    }
  }, [v.heart_rate]);

  return (
    <div className={`pcard st-${patient.status}`} onClick={() => onClick(patient.id)}>
      <div className="pcard-strip" style={{ background: sc.color }} />
      <div className="pcard-top">
        <span className="pcard-id">{patient.id}</span>
        <span className="pcard-status" style={{ color: sc.color }}>
          <span className={`sdot${patient.status==='critical'?' sdot-pulse':''}`}
                style={{ background: sc.color }} />
          {sc.label}
        </span>
      </div>
      <div className="pcard-name">{patient.name}</div>
      <div className="pcard-meta">
        <span>{patient.age}y · {patient.gender}</span>
        <span className="pcard-ward">{patient.ward}</span>
      </div>
      <div className="pcard-conds">
        {(patient.conditions||[]).slice(0,2).map((c,i)=>(
          <span key={i} className="ctag">{c}</span>
        ))}
        {(patient.conditions||[]).length>2 &&
          <span className="ctag ctag-more">+{patient.conditions.length-2}</span>}
      </div>
      <div className="vgrid">
        <VBadge label="HR"   value={v.heart_rate?.toFixed(0)}  unit=" bpm"  alert={v.heart_rate>120||v.heart_rate<50}/>
        <VBadge label="BP"   value={v.bp_systolic?`${v.bp_systolic}/${v.bp_diastolic}`:null} unit=" mmHg" alert={v.bp_systolic>180}/>
        <VBadge label="SpO₂" value={v.spo2?.toFixed(1)}        unit="%"    alert={v.spo2<92}/>
        <VBadge label="Temp" value={v.temperature?.toFixed(1)} unit="°F"   alert={v.temperature>102}/>
        <VBadge label="RR"   value={v.respiratory_rate?.toFixed(0)} unit="/min" alert={v.respiratory_rate>28}/>
        <div className="vb risk-vb" style={{ borderColor: RC[patient.risk] }}>
          <span className="vb-lbl">RISK</span>
          <span className="vb-val" style={{ color: RC[patient.risk] }}>
            {patient.risk?.toUpperCase()||'—'}
          </span>
        </div>
      </div>
      <div className={`mini-ecg${flash?' mini-ecg-flash':''}`}>
        <svg viewBox="0 0 120 36" width="100%">
          <polyline points="0,18 14,18 22,6 30,30 38,4 46,18 60,18 68,10 78,26 88,18 102,18 120,18"
            fill="none" stroke={sc.color} strokeWidth="1.5" strokeLinecap="round" opacity="0.75"/>
        </svg>
      </div>
      <div className="pcard-foot">
        <span className="pcard-doc">👨‍⚕️ {patient.doctor}</span>
        <span className="pcard-view">Details →</span>
      </div>
    </div>
  );
}

function AlertTicker({ alerts }) {
  const [idx, setIdx] = useState(0);
  useEffect(() => {
    if (!alerts.length) return;
    const t = setInterval(() => setIdx(i => (i+1) % alerts.length), 4000);
    return () => clearInterval(t);
  }, [alerts.length]);
  if (!alerts.length) return null;
  const a = alerts[idx];
  return (
    <div className="alert-ticker">
      <span className="at-icon">⚠</span>
      <span className="at-badge">{a.severity?.toUpperCase()}</span>
      <span className="at-pt">[{a.patient_id}] {a.patient_name}</span>
      <span className="at-msg">{a.message}</span>
      <span className="at-time">{new Date(a.timestamp).toLocaleTimeString()}</span>
      {alerts.length > 1 &&
        <span className="at-count">{idx+1}/{alerts.length}</span>}
    </div>
  );
}

export default function Dashboard() {
  const [patients, setPatients] = useState({});
  const [alerts, setAlerts]     = useState([]);
  const [stats, setStats]       = useState({total:0,critical:0,warning:0,normal:0});
  const [dbStats, setDbStats]   = useState(null);
  const [connected, setConnected] = useState(false);
  const [search, setSearch]     = useState('');
  const [filterStatus, setFilterStatus] = useState('all');
  const [filterWard, setFilterWard]     = useState('all');
  const [sortBy, setSortBy]     = useState('severity');
  const wsRef = useRef(null);
  const navigate = useNavigate();

  const recalcStats = useCallback((pts) => {
    const arr = Object.values(pts);
    setStats({ total:arr.length,
      critical:arr.filter(p=>p.status==='critical').length,
      warning: arr.filter(p=>p.status==='warning').length,
      normal:  arr.filter(p=>p.status==='normal').length });
  }, []);

  // Initial fetch
  useEffect(() => {
    fetch(`${API}/api/patients`)
      .then(r=>r.json()).then(data=>{
        const m={};
        data.forEach(p=>m[p.id]=p);
        setPatients(m); recalcStats(m);
      }).catch(()=>{});
    fetch(`${API}/api/alerts`)
      .then(r=>r.json()).then(setAlerts).catch(()=>{});
    fetch(`${API}/api/db/summary`)
      .then(r=>r.json()).then(setDbStats).catch(()=>{});
    const iv = setInterval(() => {
      fetch(`${API}/api/db/summary`).then(r=>r.json()).then(setDbStats).catch(()=>{});
    }, 10000);
    return () => clearInterval(iv);
  }, [recalcStats]);

  // WebSocket
  useEffect(() => {
    const url = `${WS||'ws://localhost:8000'}/ws/dashboard`;
    const connect = () => {
      const ws = new WebSocket(url);
      wsRef.current = ws;
      ws.onopen  = () => setConnected(true);
      ws.onclose = () => { setConnected(false); setTimeout(connect, 3000); };
      ws.onerror = () => ws.close();
      ws.onmessage = (e) => {
        const msg = JSON.parse(e.data);
        if (msg.type === 'snapshot') {
          setPatients(prev => {
            const next = {...prev};
            msg.data.forEach(p => {
              next[p.patient_id] = {
                ...(next[p.patient_id]||{}),
                id:p.patient_id, name:p.patient_name, ward:p.ward, risk:p.risk,
                age:p.age, gender:p.gender, doctor:p.doctor,
                blood_group:p.blood_group, conditions:p.conditions||[],
                current_vitals:p.vitals, status:p.status, last_updated:p.timestamp,
              };
            });
            recalcStats(next); return next;
          });
        } else if (msg.type === 'vitals_update') {
          const d = msg.data;
          setPatients(prev => {
            const next = {...prev,
              [d.patient_id]: {
                ...(prev[d.patient_id]||{}),
                id:d.patient_id, name:d.patient_name||prev[d.patient_id]?.name,
                ward:d.ward||prev[d.patient_id]?.ward,
                risk:d.risk||prev[d.patient_id]?.risk,
                current_vitals:d.vitals, status:d.status, last_updated:d.timestamp,
              }};
            recalcStats(next); return next;
          });
        } else if (msg.type === 'alert') {
          setAlerts(prev => [...prev.slice(-99), msg.data]);
        }
      };
    };
    connect();
    return () => wsRef.current?.close();
  }, [recalcStats]);

  const allPts = Object.values(patients);
  const wards  = [...new Set(allPts.map(p=>p.ward).filter(Boolean))].sort();

  const filtered = allPts
    .filter(p => {
      const q = search.toLowerCase();
      const matchS = !search || p.name?.toLowerCase().includes(q) || p.id?.toLowerCase().includes(q);
      const matchF = filterStatus === 'all' || p.status === filterStatus;
      const matchW = filterWard   === 'all' || p.ward   === filterWard;
      return matchS && matchF && matchW;
    })
    .sort((a,b) => {
      if (sortBy === 'severity') {
        const o = {critical:0,warning:1,normal:2,unknown:3};
        return (o[a.status]??3)-(o[b.status]??3);
      } else if (sortBy === 'name') {
        return a.name?.localeCompare(b.name)||0;
      } else if (sortBy === 'ward') {
        return a.ward?.localeCompare(b.ward)||0;
      }
      return 0;
    });

  return (
    <div className="dash">
      <div className="bg-grid" /><div className="scanline" />

      {/* Header */}
      <header className="dash-hdr">
        <div className="hdr-left">
          <div className="logo">
            <span className="logo-x">✚</span>
            <span className="logo-t">MedStream</span>
            <span className="logo-s">PATIENT MONITORING</span>
          </div>
          <div className={`live-pill ${connected?'live':'dead'}`}>
            <span className="live-dot"/>{connected?'KAFKA LIVE':'RECONNECTING'}
          </div>
        </div>
        <div className="hdr-right">
          <div className="clock" id="clock">{new Date().toLocaleString('en-IN',{timeZone:'Asia/Kolkata'})}</div>
          {dbStats && (
            <div className="db-badge">
              🗄 {dbStats.vitals_records?.toLocaleString()} vitals · {dbStats.alerts} alerts · {dbStats.ml_predictions} predictions
            </div>
          )}
        </div>
      </header>

      <AlertTicker alerts={alerts.slice(-20)} />

      {/* Stats bar */}
      <div className="stats-row">
        <div className="stat"><span className="sn" style={{color:'#00e5ff'}}>{stats.total}</span><span className="sl">PATIENTS</span></div>
        <div className="stat"><span className="sn cr">{stats.critical}</span><span className="sl">CRITICAL</span></div>
        <div className="stat"><span className="sn cw">{stats.warning}</span><span className="sl">WARNING</span></div>
        <div className="stat"><span className="sn cn">{stats.normal}</span><span className="sl">STABLE</span></div>
        {dbStats && <div className="stat"><span className="sn" style={{color:'#00ffa3'}}>{dbStats.patients}</span><span className="sl">IN DATABASE</span></div>}
        <div className="stat kafka-st"><span className="sn kafka-glow">⚡</span><span className="sl">KAFKA · 4s</span></div>
      </div>

      {/* Filters */}
      <div className="filters">
        <input className="srch" placeholder="🔍 Search name or ID..." value={search}
          onChange={e=>setSearch(e.target.value)}/>
        <div className="fbtngrp">
          {['all','critical','warning','normal'].map(s=>(
            <button key={s} className={`fbtn${filterStatus===s?' fa':''} f${s}`}
              onClick={()=>setFilterStatus(s)}>{s.toUpperCase()}</button>
          ))}
        </div>
        <select className="wsel" value={filterWard} onChange={e=>setFilterWard(e.target.value)}>
          <option value="all">All Wards ({allPts.length})</option>
          {wards.map(w=>(
            <option key={w} value={w}>{w} ({allPts.filter(p=>p.ward===w).length})</option>
          ))}
        </select>
        <select className="wsel" value={sortBy} onChange={e=>setSortBy(e.target.value)}>
          <option value="severity">Sort: Severity</option>
          <option value="name">Sort: Name</option>
          <option value="ward">Sort: Ward</option>
        </select>
        <div className="result-ct">{filtered.length} patients</div>
      </div>

      {/* Ward tabs */}
      <div className="ward-tabs">
        <button className={`wtab${filterWard==='all'?' wta':''}`} onClick={()=>setFilterWard('all')}>
          All <span className="wt-cnt">{allPts.length}</span>
        </button>
        {wards.map(w=>{
          const cnt = allPts.filter(p=>p.ward===w).length;
          const crit = allPts.filter(p=>p.ward===w&&p.status==='critical').length;
          return (
            <button key={w} className={`wtab${filterWard===w?' wta':''}`}
              onClick={()=>setFilterWard(w)}>
              {w} <span className="wt-cnt">{cnt}</span>
              {crit>0 && <span className="wt-alert">{crit}!</span>}
            </button>
          );
        })}
      </div>

      {/* Grid */}
      <div className="pgrid">
        {filtered.length === 0 && (
          <div className="no-data">
            <div className="no-icon">📡</div>
            <div>Waiting for Kafka stream…</div>
            <div className="no-sub">30 patients will appear as data flows in</div>
          </div>
        )}
        {filtered.map(p => (
          <PatientCard key={p.id} patient={p} onClick={id=>navigate(`/patient/${id}`)}/>
        ))}
      </div>

      <footer className="dash-foot">
        <span>MedStream v2.0 · Kafka · FastAPI · PostgreSQL · scikit-learn · React · Docker</span>
        <span>MTech Major Project 2026</span>
      </footer>
    </div>
  );
}
