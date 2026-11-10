import React from 'react';
import { Layers, ShieldCheck, AlertTriangle, AlertOctagon, ShieldAlert } from 'lucide-react';

export default function RiskDistributionCard({ transactions }) {
  const total = transactions.length || 1;
  const lowCount = transactions.filter(t => t.riskTier === 'LOW').length;
  const medCount = transactions.filter(t => t.riskTier === 'MEDIUM').length;
  const highCount = transactions.filter(t => t.riskTier === 'HIGH').length;
  const critCount = transactions.filter(t => t.riskTier === 'CRITICAL').length;

  // Use raw floating-point ratios for exact 100% CSS bar width calculation without rounding drift
  const lowRatio = (lowCount / total) * 100;
  const medRatio = (medCount / total) * 100;
  const highRatio = (highCount / total) * 100;
  const critRatio = (critCount / total) * 100;

  // Display strings
  const lowPctDisplay = lowRatio.toFixed(1);
  const medPctDisplay = medRatio.toFixed(1);
  const highPctDisplay = highRatio.toFixed(1);
  const critPctDisplay = critRatio.toFixed(1);

  return (
    <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between h-full font-sans space-y-3">

      {/* Header */}
      <div>
        <div className="flex items-center justify-between border-b border-figma-hairlineSoft pb-2 mb-2">
          <div className="flex items-center space-x-1.5">
            <Layers className="w-4 h-4 text-figma-ink" />
            <h3 className="text-body-sm font-bold text-figma-ink uppercase tracking-wide">
              Risk Tier Breakdown
            </h3>
          </div>
          <span className="text-caption font-mono">Total: {total}</span>
        </div>
        <p className="text-caption normal-case">
          Real-time segmentation based on 4-Tier Operational Policy Model.
        </p>
      </div>

      {/* Main Stacked Bar Distribution */}
      <div className="space-y-1.5 font-mono">
        <div className="flex justify-between text-caption">
          <span>Distribution Bar</span>
          <span>100% Volume</span>
        </div>
        <div className="overflow-hidden h-2.5 rounded-pill bg-figma-surfaceSoft flex border border-figma-hairline w-full">
          <div
            style={{ width: `${lowRatio}%` }}
            className="bg-figma-blockMint transition-all duration-500 ease-out h-full"
            title={`Low Risk: ${lowPctDisplay}%`}
          />
          <div
            style={{ width: `${medRatio}%` }}
            className="bg-figma-blockCream transition-all duration-500 ease-out h-full"
            title={`Medium Risk: ${medPctDisplay}%`}
          />
          <div
            style={{ width: `${highRatio}%` }}
            className="bg-figma-blockCoral transition-all duration-500 ease-out h-full"
            title={`High Risk: ${highPctDisplay}%`}
          />
          <div
            style={{ width: `${critRatio}%` }}
            className="bg-figma-blockNavy transition-all duration-500 ease-out h-full"
            title={`Critical Anomaly: ${critPctDisplay}%`}
          />
        </div>
      </div>

      {/* Individual Risk Tier Cards with Dedicated Progress Bars */}
      <div className="space-y-2 pt-1 font-mono">

        {/* LOW Risk */}
        <div className="bg-figma-blockMint p-2.5 rounded-lg space-y-1.5">
          <div className="flex items-center justify-between">
            <div className="flex items-center space-x-2">
              <ShieldCheck className="w-4 h-4 text-figma-success shrink-0" />
              <div>
                <div className="font-bold text-figma-ink">LOW RISK (0-34%)</div>
                <div className="text-caption font-sans normal-case">Auto-Approved Baseline</div>
              </div>
            </div>
            <div className="text-right font-mono">
              <div className="font-bold text-figma-ink">{lowCount}</div>
              <div className="text-caption">{lowPctDisplay}%</div>
            </div>
          </div>
          <div className="overflow-hidden h-1.5 rounded-pill bg-figma-canvas/50 w-full">
            <div
              className="h-full bg-figma-success transition-all duration-500 ease-out rounded-pill"
              style={{ width: `${lowRatio}%` }}
            />
          </div>
        </div>

        {/* MEDIUM Risk */}
        <div className="bg-figma-blockCream p-2.5 rounded-lg space-y-1.5">
          <div className="flex items-center justify-between">
            <div className="flex items-center space-x-2">
              <AlertTriangle className="w-4 h-4 text-figma-ink shrink-0" />
              <div>
                <div className="font-bold text-figma-ink">MEDIUM RISK (35-74%)</div>
                <div className="text-caption font-sans normal-case">Step-Up Auth / Challenge</div>
              </div>
            </div>
            <div className="text-right font-mono">
              <div className="font-bold text-figma-ink">{medCount}</div>
              <div className="text-caption">{medPctDisplay}%</div>
            </div>
          </div>
          <div className="overflow-hidden h-1.5 rounded-pill bg-figma-canvas/50 w-full">
            <div
              className="h-full bg-figma-ink transition-all duration-500 ease-out rounded-pill"
              style={{ width: `${medRatio}%` }}
            />
          </div>
        </div>

        {/* HIGH Risk */}
        <div className="bg-figma-blockCoral p-2.5 rounded-lg space-y-1.5">
          <div className="flex items-center justify-between">
            <div className="flex items-center space-x-2">
              <ShieldAlert className="w-4 h-4 text-figma-ink shrink-0" />
              <div>
                <div className="font-bold text-figma-ink">HIGH RISK (75-89%)</div>
                <div className="text-caption font-sans normal-case">Blocked & L2 Review</div>
              </div>
            </div>
            <div className="text-right font-mono">
              <div className="font-bold text-figma-ink">{highCount}</div>
              <div className="text-caption">{highPctDisplay}%</div>
            </div>
          </div>
          <div className="overflow-hidden h-1.5 rounded-pill bg-figma-canvas/50 w-full">
            <div
              className="h-full bg-figma-ink transition-all duration-500 ease-out rounded-pill"
              style={{ width: `${highRatio}%` }}
            />
          </div>
        </div>

        {/* CRITICAL Risk */}
        <div className="bg-figma-blockNavy p-2.5 rounded-lg space-y-1.5">
          <div className="flex items-center justify-between">
            <div className="flex items-center space-x-2">
              <AlertOctagon className="w-4 h-4 text-figma-inverseInk shrink-0" />
              <div>
                <div className="font-bold text-figma-inverseInk">CRITICAL (90-100%)</div>
                <div className="text-caption font-sans normal-case text-figma-inverseInk opacity-70">Auto-Block & Account Freeze</div>
              </div>
            </div>
            <div className="text-right font-mono">
              <div className="font-bold text-figma-inverseInk">{critCount}</div>
              <div className="text-caption text-figma-inverseInk opacity-70">{critPctDisplay}%</div>
            </div>
          </div>
          <div className="overflow-hidden h-1.5 rounded-pill bg-figma-inverseInk/20 w-full">
            <div
              className="h-full bg-figma-inverseInk transition-all duration-500 ease-out rounded-pill"
              style={{ width: `${critRatio}%` }}
            />
          </div>
        </div>

      </div>

      {/* Policy Footer */}
      <div className="pt-2 border-t border-figma-hairlineSoft text-caption flex justify-between font-mono">
        <span>Policy Model: v2.4</span>
        <span className="text-figma-success font-medium">Strict SLA Enforced</span>
      </div>

    </div>
  );
}
