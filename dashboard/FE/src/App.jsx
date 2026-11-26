import React, { useState, useCallback } from 'react';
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
import { useModelTelemetry } from './pages/model-health/useModelTelemetry';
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
  health: 'ML layer is disabled — simulated telemetry for layout only.',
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
  const modelTelemetry = useModelTelemetry(activeTab === 'health');
  const refreshMs = autoRefresh ? 60000 : 0;  // the API caches each answer for 60s (Athena)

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
          showControls={activeTab !== 'health' && activeTab !== 'generator'}
        />

        <main className="flex-1 max-w-[1600px] w-full mx-auto p-4 space-y-4">
          {activeTab === 'overview' && <OverviewView {...viewProps} />}
          {activeTab === 'intel' && <IntelligenceView {...viewProps} />}
          {activeTab === 'rules' && <RulesView {...viewProps} />}
          {activeTab === 'queue' && <AlertQueueView {...viewProps} reviews={reviews} onSelect={setSelectedAlert} />}
          {activeTab === 'accounts' && <AccountRiskView {...viewProps} />}
          {activeTab === 'health' && <ModelHealthView modelTelemetry={modelTelemetry} />}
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
