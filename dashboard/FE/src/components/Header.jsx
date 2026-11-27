import React from 'react';
import { RefreshCw, Pause, Clock } from 'lucide-react';
import { fmtNum, fmtSim, fmtTime } from '../lib/format';

// simulated time back from the run's latest event (no "whole run": on a long run it scans too much in Athena)
const WINDOWS = [
  { label: '6h', minutes: 360 },
  { label: '1d', minutes: 1440 },
  { label: '7d', minutes: 10080 },
];

export default function Header({ title, subtitle, windowMinutes, setWindowMinutes, autoRefresh, setAutoRefresh, updatedAt, simClock, showControls, refreshMinutes = 1 }) {
  return (
    <header className="bg-figma-canvas border-b border-figma-hairline px-5 py-3 sticky top-0 z-40 text-figma-ink flex items-center justify-between gap-4">
      <div className="min-w-0">
        <h1 className="text-body font-bold tracking-tight">{title}</h1>
        {subtitle && <p className="text-caption normal-case truncate">{subtitle}</p>}
      </div>

      {showControls && (
        <div className="flex items-center gap-3 text-body-sm">
          {simClock?.transactions > 0 && (
            <div
              className="flex items-center space-x-1.5 px-3 py-1.5 rounded-pill bg-figma-blockLilac font-mono"
              title={`Simulated run ${fmtSim(simClock.sim_first)} → ${fmtSim(simClock.sim_last)} · ${fmtNum(simClock.transactions)} tx · started ${fmtTime(simClock.run_started)} (real time)`}
            >
              <Clock className="w-3.5 h-3.5" />
              <span className="text-caption font-bold">SIM {fmtSim(simClock.sim_last)}</span>
            </div>
          )}

          <div className="flex items-center space-x-1 bg-figma-surfaceSoft p-1 rounded-pill border border-figma-hairline font-mono" title="Simulated time back from the latest transaction">
            {WINDOWS.map((w) => (
              <button
                key={w.minutes}
                onClick={() => setWindowMinutes(w.minutes)}
                className={`px-2.5 py-1 rounded-pill text-caption transition-colors ${
                  windowMinutes === w.minutes ? 'bg-figma-primary text-figma-onPrimary font-bold' : 'hover:bg-figma-canvas'
                }`}
              >
                {w.label}
              </button>
            ))}
          </div>

          <button
            onClick={() => setAutoRefresh(!autoRefresh)}
            title={autoRefresh ? 'Pause auto-refresh' : `Resume auto-refresh (${refreshMinutes} min)`}
            className={`flex items-center space-x-1.5 px-3 py-1.5 rounded-pill font-medium border transition-colors ${
              autoRefresh ? 'bg-figma-blockMint border-figma-blockMint text-figma-success' : 'bg-figma-canvas border-figma-hairline'
            }`}
          >
            {autoRefresh ? <RefreshCw className="w-3.5 h-3.5" /> : <Pause className="w-3.5 h-3.5" />}
            <span className="text-caption">{autoRefresh ? `LIVE · ${refreshMinutes}m` : 'PAUSED'}</span>
          </button>

          <span className="text-caption font-mono w-24 text-right">
            {updatedAt ? `updated ${updatedAt.toLocaleTimeString('en-GB', { hour12: false })}` : ''}
          </span>
        </div>
      )}
    </header>
  );
}
