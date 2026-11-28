import React, { useState, useCallback, useEffect, useRef } from 'react';
import Header from './components/Header';
import Sidebar, { TABS } from './components/Sidebar';
import AuditLogModal from './components/AuditLogModal';
import OverviewView from './pages/overview/OverviewView';
import IntelligenceView from './pages/intelligence/IntelligenceView';
import RulesView from './pages/rules/RulesView';
import AlertQueueView from './pages/alerts/AlertQueueView';
import InvestigationDrawer from './pages/alerts/InvestigationDrawer';
import AccountRiskView from './pages/accounts/AccountRiskView';
import ModelHealthView from './pages/model-health/ModelHealthView';
import BatchView from './pages/batch/BatchView';
import GeneratorView from './pages/generator/GeneratorView';
import { useApi } from './api/client';
import { useAlertChime } from './hooks/useAlertChime';
import { useReviews } from './hooks/useReviews';

const SUBTITLES = {
  overview: 'Volume, money protected and detection quality — Rule + CEP layers on the live pipeline.',
  intel: 'Which fraud scenarios are hitting us, where, through which channel, and what slips through.',
  rules: 'Precision and customer friction of every rule and CEP pattern.',
  queue: 'Alerted and blocked transactions awaiting analyst review.',
  accounts: 'Senders generating the most alerts and money flowing to mule / blacklisted accounts.',
  health: 'XGBoost scores of the ML-scored transactions against the ground-truth labels.',
  batch: 'Nightly batch output: the Gold marts of a batch day (fraud_gold) and its end-of-day report.',
  generator: 'Start, tune and stop the synthetic transaction stream sent to Kafka.',
};

const SESSION_START = {
  timestamp: new Date().toISOString(),
  eventType: 'SESSION_START',
  caseId: 'SYSTEM',
  details: 'Analyst session started. Data source: Athena over the Iceberg tables of fraud (Rule + CEP + ML decisions).',
};

export default function App() {
  const [activeTab, setActiveTab] = useState('overview');
  const [windowMinutes, setWindowMinutes] = useState(10080);  // 7 simulated days
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [updatedAt, setUpdatedAt] = useState(null);
  const [audioAlerts, setAudioAlerts] = useState(true);
  const [selectedAlert, setSelectedAlert] = useState(null);
  const [auditLogs, setAuditLogs] = useState([SESSION_START]);
  const [showAuditModal, setShowAuditModal] = useState(false);
  const [reviews, handleReview] = useReviews();
  // A benchmark puts ~35M tx a simulated day in the tables: every refresh scans far more (Athena bills per byte),
  // so the dashboard refreshes every 5 minutes while one runs, and starts on the 6h window.
  const { data: generator } = useApi('/generator/status', {}, 30000);
  const benchmark = !!generator?.run?.active && generator.run.speed === 'benchmark_6h';
  const benchmarkSeen = useRef(false);
  useEffect(() => {
    if (benchmark && !benchmarkSeen.current) {
      benchmarkSeen.current = true;
      setWindowMinutes((m) => Math.min(m, 360));
    }
  }, [benchmark]);
  const refreshMinutes = benchmark ? 5 : 1;
  const refreshMs = autoRefresh ? refreshMinutes * 60000 : 0;  // the API caches each answer for 60s (Athena)

  const { data: simClock } = useApi('/clock', {}, refreshMs);

  // open ALERTs drive the sidebar badge and the chime for newly arrived alerts
  const { data: alertFeed } = useApi('/alerts', { minutes: windowMinutes, decision: 'ALERT', limit: 1000 }, refreshMs);
  useAlertChime(alertFeed?.alerts, audioAlerts);
  const openAlerts = alertFeed ? alertFeed.alerts.filter((a) => !reviews[a.tx_id]).length : 0;

  const handleLogAudit = useCallback((auditEvent) => setAuditLogs((prev) => [auditEvent, ...prev]), []);
  const handleUpdated = useCallback(() => setUpdatedAt(new Date()), []);

  const viewProps = { windowMinutes, refreshMs, onUpdated: handleUpdated };
  const tab = TABS.find((t) => t.id === activeTab);

  return (
    <div className="min-h-screen bg-figma-canvas text-figma-ink flex font-sans selection:bg-figma-blockLilac selection:text-figma-ink">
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
          showControls={activeTab !== 'generator' && activeTab !== 'batch'}
          refreshMinutes={refreshMinutes}
        />

        <main className="flex-1 max-w-[1600px] w-full mx-auto p-4 space-y-4">
          {benchmark && activeTab !== 'generator' && (
            <div className="rounded-md bg-figma-blockCream px-3 py-2 text-caption normal-case">
              Benchmark 6h running: the tables grow by ~35M transactions a simulated day, so the charts refresh every
              5 minutes (Athena bills each query by the data it scans). Prefer the 6h window.
            </div>
          )}
          {activeTab === 'overview' && <OverviewView {...viewProps} />}
          {activeTab === 'intel' && <IntelligenceView {...viewProps} />}
          {activeTab === 'rules' && <RulesView {...viewProps} />}
          {activeTab === 'queue' && <AlertQueueView {...viewProps} reviews={reviews} onSelect={setSelectedAlert} />}
          {activeTab === 'accounts' && <AccountRiskView {...viewProps} />}
          {activeTab === 'health' && <ModelHealthView {...viewProps} />}
          {activeTab === 'batch' && <BatchView onUpdated={handleUpdated} />}
          {activeTab === 'generator' && <GeneratorView />}
        </main>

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

      {showAuditModal && <AuditLogModal logs={auditLogs} onClose={() => setShowAuditModal(false)} />}
    </div>
  );
}
