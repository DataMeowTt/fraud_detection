import React, { useState, useEffect, useCallback } from 'react';
import Header from './components/Header';
import Sidebar from './components/Sidebar';
import StreamControls from './components/StreamControls';
import KpiMetrics from './components/KpiMetrics';
import RiskDistributionCard from './components/RiskDistributionCard';
import TransactionStreamTable from './components/TransactionStreamTable';
import XaiSideDrawer from './components/XaiSideDrawer';
import AuditLogModal from './components/AuditLogModal';
import ModelHealthView from './components/ModelHealthView';
import { generateTransaction, getInitialModelTelemetry } from './services/fraudEngine';

export default function App() {
  const [activeTab, setActiveTab] = useState('stream');
  const [isStreaming, setIsStreaming] = useState(true);
  const [tps, setTps] = useState(5);
  const [fraudRatePct, setFraudRatePct] = useState(5);
  const [audioAlerts, setAudioAlerts] = useState(true);

  // Security Audit Logs
  const [auditLogs, setAuditLogs] = useState([
    {
      timestamp: new Date(Date.now() - 120000).toISOString(),
      eventType: 'SYSTEM_BOOT',
      caseId: 'SYSTEM',
      details: 'Sentinel-XAI Engine Initialized. Figma-inspired Design System Active.'
    }
  ]);
  const [showAuditModal, setShowAuditModal] = useState(false);

  // Real-Time Queue Transactions State (Strictly 10 latest items FIFO)
  const [transactions, setTransactions] = useState(() => {
    const initial = [];
    for (let i = 0; i < 10; i++) {
      initial.unshift(generateTransaction(i === 0, 0.08));
    }
    return initial;
  });

  const [selectedTx, setSelectedTx] = useState(null);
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

  const handleLogAudit = useCallback((auditEvent) => {
    setAuditLogs((prev) => [auditEvent, ...prev]);
  }, []);

  const handleAnalystDecision = useCallback((caseId, actionType) => {
    setTransactions((prev) =>
      prev.map((t) => {
        if (t.caseId !== caseId) return t;
        if (actionType === 'APPROVE') {
          return { ...t, status: 'Approved', riskTier: 'LOW', policyReason: 'Approved by Senior Analyst manual review.', badgeClass: 'bg-figma-blockMint text-figma-success border-figma-blockMint' };
        } else if (actionType === 'CONFIRM_FRAUD_FREEZE') {
          return { ...t, status: 'Blocked', riskTier: 'CRITICAL', policyReason: 'Confirmed Fraud by Senior Analyst; Account Frozen.', badgeClass: 'bg-figma-blockNavy text-figma-inverseInk border-figma-blockNavy' };
        } else if (actionType === 'ESCALATE_L2') {
          return { ...t, status: 'Challenge', riskTier: 'HIGH', policyReason: 'Escalated to Level 2 Operations Queue.', badgeClass: 'bg-figma-blockCoral text-figma-ink border-figma-blockCoral' };
        }
        return t;
      })
    );
  }, []);

  const addTransaction = useCallback((newTx) => {
    setTransactions((prev) => [newTx, ...prev].slice(0, 10));

    setModelTelemetry((prev) => {
      const cm = { ...prev.confusionMatrix };
      if (newTx.status === 'Blocked') {
        cm.truePositive += 1;
        playAlertSound();
      } else if (newTx.status === 'Challenge') {
        cm.falsePositive += 1;
      } else {
        cm.trueNegative += 1;
      }

      const nowStr = new Date().toLocaleTimeString('en-US', { hour12: false, minute: '2-digit', second: '2-digit' });
      const history = [...prev.systemStatsHistory.slice(1), {
        time: nowStr,
        latencyMs: newTx.processingLatencyMs,
        tps: tps,
        fraudRatePct: fraudRatePct
      }];

      return {
        ...prev,
        totalEvaluated: prev.totalEvaluated + 1,
        confusionMatrix: cm,
        systemStatsHistory: history
      };
    });
  }, [playAlertSound, tps, fraudRatePct]);

  useEffect(() => {
    if (!isStreaming) return;
    const intervalMs = Math.max(20, Math.floor(1000 / tps));
    const interval = setInterval(() => {
      const targetFraudRate = fraudRatePct / 100;
      const tx = generateTransaction(false, targetFraudRate);
      addTransaction(tx);
    }, intervalMs);

    return () => clearInterval(interval);
  }, [isStreaming, tps, fraudRatePct, addTransaction]);

  const handleInjectFraud = () => {
    const forcedFraudTx = generateTransaction(true, 1.0);
    addTransaction(forcedFraudTx);
    setSelectedTx(forcedFraudTx);
  };

  const handleInjectNormal = () => {
    const normalTx = generateTransaction(false, 0.0);
    addTransaction(normalTx);
  };

  const handleClearStream = () => setTransactions([]);

  const handleExportCsv = () => {
    if (transactions.length === 0) return;
    const headers = ['CaseID', 'TxID', 'Timestamp', 'MaskedAccountID', 'Channel', 'Amount', 'Merchant', 'RiskTier', 'Score', 'Status', 'LatencyMs'];
    const rows = transactions.map(t => [
      t.caseId, t.txId, t.timestamp, t.maskedAccountId, `"${t.channel}"`, t.amount, `"${t.merchant}"`, t.riskTier, t.fraudScore, t.status, t.processingLatencyMs
    ]);
    const csvContent = 'data:text/csv;charset=utf-8,' + [headers.join(','), ...rows.map(e => e.join(','))].join('\n');
    const encodedUri = encodeURI(csvContent);
    const link = document.createElement('a');
    link.setAttribute('href', encodedUri);
    link.setAttribute('download', `GoogleCloud_Sentinel_Export_${Date.now()}.csv`);
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
  };

  const totalProcessed = modelTelemetry.totalEvaluated;
  const flaggedCount = transactions.filter(t => t.status === 'Blocked').length;
  const challengeCount = transactions.filter(t => t.status === 'Challenge').length;

  return (
    <div className="min-h-screen bg-figma-canvas text-figma-ink flex font-sans selection:bg-figma-blockLilac selection:text-figma-ink">

      {/* Vertical Icon Rail */}
      <Sidebar
        activeTab={activeTab}
        setActiveTab={setActiveTab}
        audioAlerts={audioAlerts}
        setAudioAlerts={setAudioAlerts}
        onOpenAuditLog={() => setShowAuditModal(true)}
      />

      <div className="flex-1 min-w-0 flex flex-col">

        {/* Header */}
        <Header />

        {/* Main Viewport Container */}
        <main className="flex-1 max-w-[1600px] w-full mx-auto p-4 space-y-4">

          {/* Stream Controls Bar */}
          <StreamControls
            isStreaming={isStreaming}
            setIsStreaming={setIsStreaming}
            tps={tps}
            setTps={setTps}
            fraudRatePct={fraudRatePct}
            setFraudRatePct={setFraudRatePct}
            onInjectFraud={handleInjectFraud}
            onInjectNormal={handleInjectNormal}
            onClearStream={handleClearStream}
            onExportCsv={handleExportCsv}
          />

          {/* Tab 1: High Density Queue Feed */}
          {activeTab === 'stream' && (
            <div className="space-y-4">
              {/* Top Metric Row */}
              <KpiMetrics
                telemetry={modelTelemetry}
                totalProcessed={totalProcessed}
                flaggedCount={flaggedCount}
                challengeCount={challengeCount}
                tps={tps}
              />

              {/* Second Tier (30% Left Risk Distribution | 70% Right Live Feed) */}
              <div className="grid grid-cols-1 lg:grid-cols-10 gap-4">

                {/* Left Column (30% width) */}
                <div className="lg:col-span-3">
                  <RiskDistributionCard transactions={transactions} />
                </div>

                {/* Right Column (70% width) */}
                <div className="lg:col-span-7">
                  <TransactionStreamTable
                    transactions={transactions}
                    onSelectTransaction={(tx) => setSelectedTx(tx)}
                    isStreaming={isStreaming}
                  />
                </div>

              </div>
            </div>
          )}

          {/* Tab 2: Model Performance Metrics */}
          {activeTab === 'health' && (
            <ModelHealthView modelTelemetry={modelTelemetry} />
          )}

        </main>

        {/* Footer */}
        <footer className="border-t border-figma-hairline bg-figma-canvas py-2.5 text-center text-caption font-sans normal-case opacity-70">
          Fraud Detection in Bank Transaction
        </footer>

      </div>

      {/* Slide-Over XAI Resource Details Panel */}
      {selectedTx && (
        <XaiSideDrawer
          transaction={selectedTx}
          onClose={() => setSelectedTx(null)}
          onLogAudit={handleLogAudit}
          onAnalystDecision={handleAnalystDecision}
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
