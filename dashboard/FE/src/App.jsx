import React, { useState, useEffect, useCallback, useRef } from 'react';
import Header from './components/Header';
import Sidebar, { TABS } from './components/Sidebar';
import OverviewView from './components/OverviewView';
import IntelligenceView from './components/IntelligenceView';
import RulesView from './components/RulesView';
import AlertQueueView from './components/AlertQueueView';
import AccountRiskView from './components/AccountRiskView';
import InvestigationDrawer from './components/InvestigationDrawer';
import AuditLogModal from './components/AuditLogModal';
import ModelHealthView from './components/ModelHealthView';
import { useApi } from './services/api';
import { generateTransaction, getInitialModelTelemetry } from './services/fraudEngine';

const SUBTITLES = {
  overview: 'Volume, money protected and detection quality — Rule + CEP layers on the live pipeline.',
  intel: 'Which fraud scenarios are hitting us, where, through which channel, and what slips through.',
  rules: 'Precision and customer friction of every rule and CEP pattern.',
  queue: 'Alerted and blocked transactions awaiting analyst review.',
  accounts: 'Senders generating the most alerts and money flowing to mule / blacklisted accounts.',
  health: 'ML layer is disabled — simulated telemetry for layout only.',
};

const REVIEWS_KEY = 'fraud-dashboard-reviews';

function loadReviews() {
  try {
    return JSON.parse(localStorage.getItem(REVIEWS_KEY)) || {};
  } catch {
    return {};
  }
}

export default function App() {
  const [activeTab, setActiveTab] = useState('overview');
  const [windowMinutes, setWindowMinutes] = useState(0);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [updatedAt, setUpdatedAt] = useState(null);
  const [audioAlerts, setAudioAlerts] = useState(true);
  const [selectedAlert, setSelectedAlert] = useState(null);
  const [reviews, setReviews] = useState(loadReviews);
  const refreshMs = autoRefresh ? 10000 : 0;

  // Security Audit Logs
  const [auditLogs, setAuditLogs] = useState([
    {
      timestamp: new Date().toISOString(),
      eventType: 'SESSION_START',
      caseId: 'SYSTEM',
      details: 'Analyst session started. Data source: ClickHouse fraud_detection (Rule + CEP decisions).'
    }
  ]);
  const [showAuditModal, setShowAuditModal] = useState(false);

  // Model Health stays a simulation until the ML layer is re-enabled
  const [modelTelemetry, setModelTelemetry] = useState(getInitialModelTelemetry);

  // Soft, pleasant dual-tone sine chime sound generator
  const playAlertSound = useCallback(() => {
    if (!audioAlerts) return;
    try {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      if (!AudioCtx) return;
      const ctx = new AudioCtx();
      const now = ctx.currentTime;

      // Tone 1: Gentle C5 Sine Chime (523.25 Hz)
      const osc1 = ctx.createOscillator();
      const gain1 = ctx.createGain();
      osc1.type = 'sine';
      osc1.frequency.setValueAtTime(523.25, now);
      gain1.gain.setValueAtTime(0.001, now);
      gain1.gain.linearRampToValueAtTime(0.05, now + 0.02);
      gain1.gain.exponentialRampToValueAtTime(0.0001, now + 0.35);
      osc1.connect(gain1);
      gain1.connect(ctx.destination);
      osc1.start(now);
      osc1.stop(now + 0.35);

      // Tone 2: Soft E5 Harmonic Chime (659.25 Hz) with 60ms offset
      const osc2 = ctx.createOscillator();
      const gain2 = ctx.createGain();
      osc2.type = 'sine';
      osc2.frequency.setValueAtTime(659.25, now + 0.06);
      gain2.gain.setValueAtTime(0.001, now + 0.06);
      gain2.gain.linearRampToValueAtTime(0.04, now + 0.08);
      gain2.gain.exponentialRampToValueAtTime(0.0001, now + 0.4);
      osc2.connect(gain2);
      gain2.connect(ctx.destination);
      osc2.start(now + 0.06);
      osc2.stop(now + 0.4);
    } catch (e) {}
  }, [audioAlerts]);

  const { data: simClock } = useApi('/clock', {}, refreshMs);

  // Open ALERTs drive the sidebar badge and the chime for newly arrived alerts
  const { data: alertFeed } = useApi('/alerts', { minutes: windowMinutes, decision: 'ALERT', limit: 1000 }, refreshMs);
  const seenAlerts = useRef(null);
  useEffect(() => {
    if (!alertFeed) return;
    const ids = alertFeed.alerts.map((a) => a.tx_id);
    if (seenAlerts.current && ids.some((id) => !seenAlerts.current.has(id))) playAlertSound();
    seenAlerts.current = new Set(ids);
  }, [alertFeed, playAlertSound]);
  const openAlerts = alertFeed ? alertFeed.alerts.filter((a) => !reviews[a.tx_id]).length : 0;

  useEffect(() => {
    try {
      localStorage.setItem(REVIEWS_KEY, JSON.stringify(reviews));
    } catch {}
  }, [reviews]);

  useEffect(() => {
    if (activeTab !== 'health') return undefined;
    const interval = setInterval(() => {
      const tx = generateTransaction(false, 0.05);
      setModelTelemetry((prev) => {
        const cm = { ...prev.confusionMatrix };
        if (tx.status === 'Blocked') cm.truePositive += 1;
        else if (tx.status === 'Challenge') cm.falsePositive += 1;
        else cm.trueNegative += 1;
        const time = new Date().toLocaleTimeString('en-US', { hour12: false, minute: '2-digit', second: '2-digit' });
        return {
          ...prev,
          totalEvaluated: prev.totalEvaluated + 1,
          confusionMatrix: cm,
          systemStatsHistory: [...prev.systemStatsHistory.slice(1), { time, latencyMs: tx.processingLatencyMs, tps: 5, fraudRatePct: 5 }],
        };
      });
    }, 200);
    return () => clearInterval(interval);
  }, [activeTab]);

  const handleLogAudit = useCallback((auditEvent) => {
    setAuditLogs((prev) => [auditEvent, ...prev]);
  }, []);

  const handleReview = useCallback((txId, action) => {
    setReviews((prev) => ({ ...prev, [txId]: { action, at: new Date().toISOString() } }));
  }, []);

  const handleUpdated = useCallback(() => setUpdatedAt(new Date()), []);

  const viewProps = { windowMinutes, refreshMs, onUpdated: handleUpdated };
  const tab = TABS.find((t) => t.id === activeTab);

  return (
    <div className="min-h-screen bg-figma-canvas text-figma-ink flex font-sans selection:bg-figma-blockLilac selection:text-figma-ink">

      {/* Vertical Icon Rail */}
      <Sidebar
        activeTab={activeTab}
        setActiveTab={setActiveTab}
        openAlerts={openAlerts}
        audioAlerts={audioAlerts}
        setAudioAlerts={setAudioAlerts}
        onOpenAuditLog={() => setShowAuditModal(true)}
      />

      <div className="flex-1 min-w-0 flex flex-col">

        <Header
          title={tab.label}
          subtitle={SUBTITLES[activeTab]}
          windowMinutes={windowMinutes}
          setWindowMinutes={setWindowMinutes}
          autoRefresh={autoRefresh}
          setAutoRefresh={setAutoRefresh}
          updatedAt={updatedAt}
          simClock={simClock}
          showControls={activeTab !== 'health'}
        />

        <main className="flex-1 max-w-[1600px] w-full mx-auto p-4 space-y-4">
          {activeTab === 'overview' && <OverviewView {...viewProps} />}
          {activeTab === 'intel' && <IntelligenceView {...viewProps} />}
          {activeTab === 'rules' && <RulesView {...viewProps} />}
          {activeTab === 'queue' && <AlertQueueView {...viewProps} reviews={reviews} onSelect={setSelectedAlert} />}
          {activeTab === 'accounts' && <AccountRiskView {...viewProps} />}
          {activeTab === 'health' && <ModelHealthView modelTelemetry={modelTelemetry} />}
        </main>

        {/* Footer */}
        <footer className="border-t border-figma-hairline bg-figma-canvas py-2.5 text-center text-caption font-sans normal-case opacity-70">
          Fraud Detection in Bank Transaction
        </footer>

      </div>

      {selectedAlert && (
        <InvestigationDrawer
          alert={selectedAlert}
          review={reviews[selectedAlert.tx_id]}
          onClose={() => setSelectedAlert(null)}
          onReview={handleReview}
          onLogAudit={handleLogAudit}
        />
      )}

      {/* Audit Log Modal */}
      {showAuditModal && (
        <AuditLogModal
          logs={auditLogs}
          onClose={() => setShowAuditModal(false)}
        />
      )}

    </div>
  );
}
