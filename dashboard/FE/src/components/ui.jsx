import React from 'react';
import { AlertTriangle, Loader2 } from 'lucide-react';
import { DECISION_BADGE } from '../services/format';

export function Card({ title, icon: Icon, right, subtitle, children, className = '' }) {
  return (
    <div className={`bg-figma-canvas border border-figma-hairline rounded-lg p-4 font-sans flex flex-col ${className}`}>
      {(title || right) && (
        <div className="flex items-center justify-between border-b border-figma-hairlineSoft pb-2 mb-3">
          <div className="flex items-center space-x-1.5">
            {Icon && <Icon className="w-4 h-4 text-figma-ink" />}
            <h3 className="text-body-sm font-bold text-figma-ink uppercase tracking-wide">{title}</h3>
          </div>
          {right && <div className="text-caption font-mono">{right}</div>}
        </div>
      )}
      {subtitle && <p className="text-caption normal-case -mt-1 mb-3">{subtitle}</p>}
      <div className="flex-1 min-h-0">{children}</div>
    </div>
  );
}

export function StatCard({ label, icon: Icon, value, valueClass = 'text-figma-ink', sub, tone }) {
  const toneClass = {
    navy: 'bg-figma-blockNavy text-figma-inverseInk border-figma-blockNavy',
    coral: 'bg-figma-blockCoral border-figma-blockCoral',
    cream: 'bg-figma-blockCream border-figma-blockCream',
    mint: 'bg-figma-blockMint border-figma-blockMint',
    pink: 'bg-figma-blockPink border-figma-blockPink',
  }[tone] || 'bg-figma-canvas border-figma-hairline';
  return (
    <div className={`border rounded-lg p-4 flex flex-col justify-between ${toneClass}`}>
      <div className="flex items-center justify-between">
        <span className="text-caption uppercase font-medium">{label}</span>
        {Icon && <Icon className="w-4 h-4" />}
      </div>
      <div className="mt-2">
        <div className={`text-card-title leading-tight font-mono ${tone === 'navy' ? '' : valueClass}`}>{value}</div>
        {sub && <div className="text-caption font-mono mt-0.5">{sub}</div>}
      </div>
    </div>
  );
}

export function Delta({ value, inverse = false }) {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return <span className="opacity-60">no previous period</span>;
  }
  const up = value >= 0;
  const good = inverse ? !up : up;
  return (
    <span className={good ? 'text-figma-success' : 'text-figma-accentMagenta'}>
      {up ? '▲' : '▼'} {Math.abs(value).toFixed(1)}% vs prev.
    </span>
  );
}

export function DecisionBadge({ decision }) {
  return (
    <span className={`px-2.5 py-0.5 rounded-pill text-caption font-bold font-mono ${DECISION_BADGE[decision] || 'bg-figma-surfaceSoft'}`}>
      {decision}
    </span>
  );
}

export function ErrorBanner({ error }) {
  if (!error) return null;
  return (
    <div className="flex items-start space-x-2 bg-figma-blockPink border border-figma-blockPink rounded-lg px-4 py-3 text-body-sm font-sans">
      <AlertTriangle className="w-4 h-4 mt-0.5 shrink-0" />
      <div>
        <div className="font-bold">Cannot load data from the dashboard API</div>
        <div className="font-mono text-caption normal-case mt-0.5">{error}</div>
        <div className="text-caption normal-case mt-1 opacity-70">
          Check that Dashboard/BE is running (uvicorn app:app --port 8000) and ClickHouse is up.
        </div>
      </div>
    </div>
  );
}

export function Loading() {
  return (
    <div className="flex items-center justify-center py-16 text-body-sm opacity-60">
      <Loader2 className="w-4 h-4 animate-spin mr-2" /> Loading…
    </div>
  );
}

export function Empty({ children = 'No data in the selected window.' }) {
  return <div className="text-center py-10 text-body-sm opacity-50">{children}</div>;
}

export function ChartTooltip({ active, payload, label, labelFormatter, valueFormatter = (v) => v }) {
  if (!active || !payload?.length) return null;
  return (
    <div className="bg-figma-canvas border border-figma-hairline rounded-md shadow-elev-2 px-3 py-2 text-caption font-mono">
      <div className="font-bold mb-1">{labelFormatter ? labelFormatter(label) : label}</div>
      {payload.map((p) => (
        <div key={p.dataKey} className="flex items-center space-x-2">
          <span className="w-2 h-2 rounded-full" style={{ background: p.color || p.fill }} />
          <span>{p.name}:</span>
          <span className="font-bold">{valueFormatter(p.value, p.dataKey)}</span>
        </div>
      ))}
    </div>
  );
}
