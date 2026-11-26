import React from 'react';
import { Layers, ShieldCheck, AlertTriangle, AlertOctagon } from 'lucide-react';
import { Card } from '../../components/ui';
import { fmtNum, fmtVnd } from '../../lib/format';

const TIERS = [
  { key: 'approved', amountKey: null, label: 'APPROVED', note: 'Passed every rule & CEP pattern', icon: ShieldCheck, box: 'bg-figma-blockMint', bar: 'bg-figma-success', iconClass: 'text-figma-success', dark: false },
  { key: 'alerts', amountKey: 'alert_amount', label: 'ALERT', note: 'Held for analyst review', icon: AlertTriangle, box: 'bg-figma-blockCream', bar: 'bg-figma-ink', iconClass: 'text-figma-ink', dark: false },
  { key: 'blocked', amountKey: 'blocked_amount', label: 'BLOCK', note: 'Stopped automatically', icon: AlertOctagon, box: 'bg-figma-blockNavy', bar: 'bg-figma-inverseInk', iconClass: 'text-figma-inverseInk', dark: true },
];

export default function DecisionBreakdownCard({ current }) {
  const total = current.total || 0;
  const ratio = (n) => (total ? (100 * n) / total : 0);

  return (
    <Card title="Decision Breakdown" icon={Layers} right={`Total: ${fmtNum(total)}`} className="h-full">
      <div className="space-y-3 font-mono">
        <div className="overflow-hidden h-2.5 rounded-pill bg-figma-surfaceSoft flex border border-figma-hairline w-full">
          <div style={{ width: `${ratio(current.approved)}%` }} className="bg-figma-blockMint h-full transition-all duration-500" />
          <div style={{ width: `${ratio(current.alerts)}%` }} className="bg-figma-blockCream h-full transition-all duration-500" />
          <div style={{ width: `${ratio(current.blocked)}%` }} className="bg-figma-blockNavy h-full transition-all duration-500" />
        </div>

        {TIERS.map(({ key, amountKey, label, note, icon: Icon, box, bar, iconClass, dark }) => (
          <div key={key} className={`${box} p-2.5 rounded-lg space-y-1.5`}>
            <div className="flex items-center justify-between">
              <div className="flex items-center space-x-2">
                <Icon className={`w-4 h-4 shrink-0 ${iconClass}`} />
                <div>
                  <div className={`font-bold ${dark ? 'text-figma-inverseInk' : 'text-figma-ink'}`}>{label}</div>
                  <div className={`text-caption font-sans normal-case ${dark ? 'text-figma-inverseInk opacity-70' : ''}`}>
                    {note}{amountKey ? ` · ${fmtVnd(current[amountKey])}` : ''}
                  </div>
                </div>
              </div>
              <div className={`text-right ${dark ? 'text-figma-inverseInk' : ''}`}>
                <div className="font-bold">{fmtNum(current[key])}</div>
                <div className={`text-caption ${dark ? 'opacity-70' : ''}`}>{ratio(current[key]).toFixed(2)}%</div>
              </div>
            </div>
            <div className={`overflow-hidden h-1.5 rounded-pill w-full ${dark ? 'bg-figma-inverseInk/20' : 'bg-figma-canvas/50'}`}>
              <div className={`h-full rounded-pill transition-all duration-500 ${bar}`} style={{ width: `${Math.max(ratio(current[key]), current[key] ? 1 : 0)}%` }} />
            </div>
          </div>
        ))}
      </div>
    </Card>
  );
}
