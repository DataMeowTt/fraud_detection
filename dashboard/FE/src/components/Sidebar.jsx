import React from 'react';
import { LayoutDashboard, Radar, ListChecks, Inbox, Users, Cpu, Database, Send, FileText, Volume2, VolumeX } from 'lucide-react';
import uetLogo from '../assets/logo.png';

export const TABS = [
  { id: 'overview', label: 'Executive Overview', icon: LayoutDashboard },
  { id: 'intel', label: 'Fraud Intelligence', icon: Radar },
  { id: 'rules', label: 'Rule Effectiveness', icon: ListChecks },
  { id: 'queue', label: 'Alert Queue', icon: Inbox },
  { id: 'accounts', label: 'Account Risk', icon: Users },
  { id: 'health', label: 'Model Health', icon: Cpu },
  { id: 'batch', label: 'Batch / Gold', icon: Database },
  { id: 'generator', label: 'Transaction Generator', icon: Send },
];

export default function Sidebar({
  activeTab,
  setActiveTab,
  openAlerts,
  audioAlerts,
  setAudioAlerts,
  onOpenAuditLog
}) {
  return (
    <aside className="w-20 shrink-0 h-screen sticky top-0 bg-figma-canvas border-r border-figma-hairline flex flex-col items-center py-4 gap-2 z-50">

      {/* Logo mark */}
      <img src={uetLogo} alt="UET" className="w-14 h-auto object-contain mb-3" />

      {TABS.map(({ id, label, icon: Icon }) => (
        <button
          key={id}
          onClick={() => setActiveTab(id)}
          title={label}
          className={`relative w-10 h-10 flex items-center justify-center rounded-full transition-colors ${
            activeTab === id ? 'bg-figma-primary text-figma-onPrimary' : 'text-figma-ink hover:bg-figma-surfaceSoft'
          }`}
        >
          <Icon className="w-4 h-4" />
          {id === 'queue' && openAlerts > 0 && (
            <span className="absolute -top-0.5 -right-0.5 min-w-[18px] h-[18px] px-1 rounded-pill bg-figma-accentMagenta text-figma-inverseInk text-[10px] font-bold font-mono flex items-center justify-center">
              {openAlerts > 99 ? '99+' : openAlerts}
            </span>
          )}
        </button>
      ))}

      <button
        onClick={onOpenAuditLog}
        title="Audit Log"
        className="w-10 h-10 flex items-center justify-center rounded-full text-figma-ink hover:bg-figma-surfaceSoft transition-colors"
      >
        <FileText className="w-4 h-4" />
      </button>

      <div className="flex-1" />

      <button
        onClick={() => setAudioAlerts(!audioAlerts)}
        title={audioAlerts ? 'Mute new-alert chime' : 'Enable new-alert chime'}
        className="w-10 h-10 flex items-center justify-center rounded-full text-figma-ink hover:bg-figma-surfaceSoft transition-colors"
      >
        {audioAlerts ? <Volume2 className="w-4 h-4" /> : <VolumeX className="w-4 h-4 opacity-40" />}
      </button>

    </aside>
  );
}
