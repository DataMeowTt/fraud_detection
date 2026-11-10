import React from 'react';
import { Activity, Cpu, FileText, Volume2, VolumeX } from 'lucide-react';
import uetLogo from '../assets/logo.png';

export default function Sidebar({
  activeTab,
  setActiveTab,
  audioAlerts,
  setAudioAlerts,
  onOpenAuditLog
}) {
  return (
    <aside className="w-20 shrink-0 h-screen sticky top-0 bg-figma-canvas border-r border-figma-hairline flex flex-col items-center py-4 gap-2 z-50">

      {/* Logo mark */}
      <img src={uetLogo} alt="UET" className="w-14 h-auto object-contain mb-3" />

      <button
        onClick={() => setActiveTab('stream')}
        title="Stream Logs"
        className={`w-10 h-10 flex items-center justify-center rounded-full transition-colors ${
          activeTab === 'stream' ? 'bg-figma-primary text-figma-onPrimary' : 'text-figma-ink hover:bg-figma-surfaceSoft'
        }`}
      >
        <Activity className="w-4 h-4" />
      </button>

      <button
        onClick={() => setActiveTab('health')}
        title="Model Health"
        className={`w-10 h-10 flex items-center justify-center rounded-full transition-colors ${
          activeTab === 'health' ? 'bg-figma-primary text-figma-onPrimary' : 'text-figma-ink hover:bg-figma-surfaceSoft'
        }`}
      >
        <Cpu className="w-4 h-4" />
      </button>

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
        title={audioAlerts ? 'Mute Alert Audio' : 'Enable Alert Audio'}
        className="w-10 h-10 flex items-center justify-center rounded-full text-figma-ink hover:bg-figma-surfaceSoft transition-colors"
      >
        {audioAlerts ? <Volume2 className="w-4 h-4" /> : <VolumeX className="w-4 h-4 opacity-40" />}
      </button>

    </aside>
  );
}
