import React from 'react';
import { Activity, ShieldAlert, DollarSign, Percent, Clock, CheckCircle2 } from 'lucide-react';

export default function KpiMetrics({ telemetry, totalProcessed, flaggedCount, challengeCount, tps }) {
  const {
    fraudLossPreventedDollars,
    slaBreachRatePct,
    falsePositiveRatePct,
    challengeQueueAgingMins,
    confirmedFraudRatePct,
    approvalRatePct,
    blockRatePct
  } = telemetry;

  const processedFraudPct = totalProcessed > 0 ? ((flaggedCount / totalProcessed) * 100).toFixed(1) : '0.0';
  const incrementalLossPrevented = fraudLossPreventedDollars + (flaggedCount * 4500);

  return (
    <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3 font-sans">

      {/* 1. Total Processed & TPS */}
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
        <div className="flex items-center justify-between text-figma-ink">
          <span className="text-caption uppercase font-medium">Total Processed</span>
          <Activity className="w-4 h-4" />
        </div>
        <div className="mt-2">
          <div className="text-card-title text-figma-ink leading-tight font-mono">{totalProcessed.toLocaleString()}</div>
          <div className="text-caption font-mono mt-0.5">{tps} TPS Stream</div>
        </div>
      </div>

      {/* 2. Flagged Transactions */}
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
        <div className="flex items-center justify-between text-figma-ink">
          <span className="text-caption uppercase font-medium">Flagged Fraud</span>
          <ShieldAlert className="w-4 h-4" />
        </div>
        <div className="mt-2">
          <div className="flex items-baseline space-x-1.5 font-mono">
            <span className="text-card-title text-figma-ink leading-tight">{flaggedCount}</span>
            <span className="text-caption">{processedFraudPct}%</span>
          </div>
          <div className="text-caption font-mono mt-0.5">{confirmedFraudRatePct}% Ground Truth</div>
        </div>
      </div>

      {/* 3. Loss Avoided ($) */}
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
        <div className="flex items-center justify-between text-figma-ink">
          <span className="text-caption uppercase font-medium">Loss Avoided ($)</span>
          <DollarSign className="w-4 h-4" />
        </div>
        <div className="mt-2">
          <div className="text-card-title text-figma-success leading-tight font-mono">${(incrementalLossPrevented / 1000).toFixed(1)}k</div>
          <div className="text-caption mt-0.5">Financial Savings</div>
        </div>
      </div>

      {/* 4. False Positive Rate (FPR %) */}
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
        <div className="flex items-center justify-between text-figma-ink">
          <span className="text-caption uppercase font-medium">False Positive (FPR)</span>
          <Percent className="w-4 h-4" />
        </div>
        <div className="mt-2">
          <div className="text-card-title text-figma-ink leading-tight font-mono">{falsePositiveRatePct}%</div>
          <div className="text-caption font-mono mt-0.5">Target &lt; 2.0%</div>
        </div>
      </div>

      {/* 5. Challenge Queue Aging */}
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
        <div className="flex items-center justify-between text-figma-ink">
          <span className="text-caption uppercase font-medium">Queue Aging</span>
          <Clock className="w-4 h-4" />
        </div>
        <div className="mt-2">
          <div className="text-card-title text-figma-ink leading-tight font-mono">{challengeQueueAgingMins} <span className="text-body-sm font-normal">m</span></div>
          <div className="text-caption font-mono mt-0.5">SLA Breach: {slaBreachRatePct}%</div>
        </div>
      </div>

      {/* 6. Approval / Block Rates (%) */}
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
        <div className="flex items-center justify-between text-figma-ink">
          <span className="text-caption uppercase font-medium">Approval / Block</span>
          <CheckCircle2 className="w-4 h-4" />
        </div>
        <div className="mt-2">
          <div className="text-card-title text-figma-ink leading-tight font-mono">{approvalRatePct}%</div>
          <div className="text-caption font-mono mt-0.5">Block Rate: {blockRatePct}%</div>
        </div>
      </div>

    </div>
  );
}
