import React, { useState } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import { X, ShieldAlert, Eye, EyeOff, Lock, Layers, CheckCircle2, AlertOctagon, CornerUpRight } from 'lucide-react';
import { ResponsiveContainer, BarChart, Bar, XAxis, YAxis, Tooltip, Cell, ReferenceLine } from 'recharts';

const severityBadgeClass = (severity) => {
  if (severity === 'CRITICAL') return 'bg-figma-blockNavy text-figma-inverseInk';
  if (severity === 'HIGH') return 'bg-figma-blockCoral text-figma-ink';
  if (severity === 'MEDIUM') return 'bg-figma-blockCream text-figma-ink';
  return 'bg-figma-blockMint text-figma-success';
};

export default function XaiSideDrawer({ transaction, onClose, onLogAudit, onAnalystDecision }) {
  const [unmasked, setUnmasked] = useState(false);

  if (!transaction) return null;

  const handleTogglePII = () => {
    const nextState = !unmasked;
    setUnmasked(nextState);
    if (nextState && onLogAudit) {
      onLogAudit({
        eventType: 'PII_UNMASK_ACCESS',
        caseId: transaction.caseId,
        details: `Analyst unmasked PII for Account ${transaction.maskedAccountId}`,
        timestamp: new Date().toISOString()
      });
    }
  };

  const handleDecision = (actionType) => {
    if (onAnalystDecision) {
      onAnalystDecision(transaction.caseId, actionType);
    }
    if (onLogAudit) {
      onLogAudit({
        eventType: 'ANALYST_DECISION',
        caseId: transaction.caseId,
        details: `Analyst executed action '${actionType}' on Case ${transaction.caseId}`,
        timestamp: new Date().toISOString()
      });
    }
    onClose();
  };

  const shapData = transaction.featureImportance.map(item => ({
    name: item.feature,
    contribution: item.contribution,
    direction: item.direction,
    description: item.description,
  }));

  return (
    <AnimatePresence>
      <div className="fixed inset-0 z-50 flex justify-end bg-figma-scrim">

        {/* Backdrop click to close */}
        <div className="absolute inset-0" onClick={onClose} />

        {/* Slide-Over Right Panel */}
        <motion.div
          initial={{ x: '100%' }}
          animate={{ x: 0 }}
          exit={{ x: '100%' }}
          transition={{ type: 'spring', damping: 25, stiffness: 280 }}
          className="relative z-10 w-full max-w-2xl bg-figma-canvas border-l border-figma-hairline h-full shadow-elev-3 flex flex-col text-figma-ink font-sans text-body-sm overflow-hidden"
        >
          {/* Header */}
          <div className="px-5 py-4 border-b border-figma-hairline bg-figma-surfaceSoft flex items-center justify-between">
            <div className="flex items-center space-x-3">
              <div className="p-2 rounded-full bg-figma-canvas border border-figma-hairline">
                <ShieldAlert className="w-4 h-4 text-figma-ink" />
              </div>
              <div>
                <div className="flex items-center space-x-2">
                  <h2 className="text-body font-bold text-figma-ink font-mono">
                    {transaction.caseId} <span className="font-normal">({transaction.txId})</span>
                  </h2>
                  <span className={`px-2.5 py-0.5 rounded-pill text-caption font-bold font-mono ${severityBadgeClass(transaction.riskTier)}`}>
                    {transaction.riskTier} RISK ({transaction.fraudScore}%)
                  </span>
                </div>
                <p className="text-caption font-mono mt-0.5">
                  Channel: {transaction.channel} | Timestamp: {transaction.timestamp}
                </p>
              </div>
            </div>

            <button
              onClick={onClose}
              className="w-9 h-9 flex items-center justify-center rounded-full bg-figma-canvas hover:bg-figma-hairlineSoft text-figma-ink border border-figma-hairline transition-colors"
            >
              <X className="w-4 h-4" />
            </button>
          </div>

          {/* Drawer Scrollable Content */}
          <div className="p-5 overflow-y-auto space-y-4 flex-1">

            {/* 1. Decision Policy & Risk Threshold Explanation */}
            <div className="bg-figma-surfaceSoft border border-figma-hairline rounded-lg p-4 space-y-2">
              <div className="flex items-center justify-between">
                <span className="font-semibold uppercase text-caption">4-Tier Decision Policy Rule</span>
                <span className="text-figma-ink font-bold text-body-sm">{transaction.actionRecommendation}</span>
              </div>

              {/* Policy Threshold Progress Bar */}
              <div className="relative pt-1">
                <div className="flex text-caption justify-between font-mono mb-1">
                  <span>LOW (0-34%)</span>
                  <span>MEDIUM (35-74%)</span>
                  <span>HIGH (75-89%)</span>
                  <span>CRITICAL (90-100%)</span>
                </div>
                <div className="overflow-hidden h-2 rounded-pill bg-figma-hairline flex">
                  <div style={{ width: '35%' }} className="bg-figma-blockMint"></div>
                  <div style={{ width: '40%' }} className="bg-figma-blockCream"></div>
                  <div style={{ width: '15%' }} className="bg-figma-blockCoral"></div>
                  <div style={{ width: '10%' }} className="bg-figma-blockNavy"></div>
                </div>
                {/* Pointer marker */}
                <div
                  className="absolute top-3.5 transform -translate-x-1/2 flex flex-col items-center"
                  style={{ left: `${Math.min(98, Math.max(2, transaction.fraudScore))}%` }}
                >
                  <div className="w-2.5 h-2.5 bg-figma-canvas rounded-full border-2 border-figma-ink"></div>
                </div>
              </div>

              <p className="text-body-sm font-sans pt-2 leading-relaxed">
                <strong className="text-figma-ink">Policy Decision Explanation: </strong>
                {transaction.policyReason}
              </p>
            </div>

            {/* 2. Transaction & PII Data Panel */}
            <div className="bg-figma-surfaceSoft border border-figma-hairline rounded-lg p-4 space-y-2.5">
              <div className="flex items-center justify-between border-b border-figma-hairlineSoft pb-2">
                <div className="flex items-center space-x-1.5">
                  <Lock className="w-4 h-4 text-figma-ink" />
                  <span className="font-bold text-figma-ink uppercase text-caption">Transaction & PII Metadata</span>
                </div>

                {/* PII Unmasking Action Toggle */}
                <button
                  onClick={handleTogglePII}
                  className={`flex items-center space-x-1 px-2.5 py-1 rounded-pill text-body-sm font-medium transition-colors ${
                    unmasked
                      ? 'bg-figma-blockCream text-figma-ink'
                      : 'bg-figma-canvas hover:bg-figma-hairlineSoft text-figma-ink border border-figma-hairline'
                  }`}
                >
                  {unmasked ? <EyeOff className="w-3.5 h-3.5" /> : <Eye className="w-3.5 h-3.5" />}
                  <span>{unmasked ? 'Mask PII' : 'Unmask PII (Audit Logged)'}</span>
                </button>
              </div>

              <div className="grid grid-cols-2 gap-3 font-mono">
                <div>
                  <span className="font-sans block text-caption normal-case">Account ID</span>
                  <span className="text-figma-ink font-bold">
                    {unmasked ? transaction.rawAccountId : transaction.maskedAccountId}
                  </span>
                </div>

                <div>
                  <span className="font-sans block text-caption normal-case">Transaction Amount</span>
                  <span className="text-figma-ink font-bold">
                    ${transaction.amount.toLocaleString(undefined, { minimumFractionDigits: 2 })}
                  </span>
                </div>

                <div>
                  <span className="font-sans block text-caption normal-case">IP Address</span>
                  <span className="text-figma-ink">
                    {unmasked ? transaction.rawIpAddress : transaction.maskedIpAddress}
                  </span>
                </div>

                <div>
                  <span className="font-sans block text-caption normal-case">Card Number</span>
                  <span className="text-figma-ink">
                    {unmasked ? `4532-8910-3341-${transaction.cardLast4}` : transaction.maskedCardNumber}
                  </span>
                </div>

                <div>
                  <span className="font-sans block text-caption normal-case">Merchant / Destination</span>
                  <span className="text-figma-ink font-sans truncate block">{transaction.merchant}</span>
                </div>

                <div>
                  <span className="font-sans block text-caption normal-case">Device & Location</span>
                  <span className="text-figma-ink font-sans truncate block">{transaction.location} ({transaction.device})</span>
                </div>
              </div>
            </div>

            {/* 3. SHAP / LIME Risk Drivers Breakdown */}
            <div className="bg-figma-surfaceSoft border border-figma-hairline rounded-lg p-4 space-y-2">
              <div className="flex items-center space-x-1.5">
                <Layers className="w-4 h-4 text-figma-ink" />
                <span className="font-bold text-figma-ink uppercase text-caption">Top SHAP Feature Risk Drivers</span>
              </div>

              {/* List View */}
              <div className="space-y-1">
                {shapData.slice(0, 5).map((item, idx) => {
                  const isPositiveRisk = item.contribution >= 0;
                  return (
                    <div
                      key={idx}
                      className="flex items-center justify-between p-2 rounded-pill bg-figma-canvas border border-figma-hairline text-body-sm"
                    >
                      <div className="flex items-center space-x-2 font-mono">
                        <span className={`font-bold ${isPositiveRisk ? 'text-figma-ink' : 'text-figma-success'}`}>
                          {item.direction}
                        </span>
                        <span className="text-figma-ink font-sans">{item.name}</span>
                      </div>
                      <div className="flex items-center space-x-2 font-mono">
                        <span className="text-caption font-sans">{item.description}</span>
                        <span className={`font-bold px-2 py-0.5 rounded-pill text-caption ${
                          isPositiveRisk ? 'bg-figma-blockCoral text-figma-ink' : 'bg-figma-blockMint text-figma-success'
                        }`}>
                          {isPositiveRisk ? `+${item.contribution}%` : `${item.contribution}%`}
                        </span>
                      </div>
                    </div>
                  );
                })}
              </div>

              {/* Horizontal Bar Chart */}
              <div className="h-44 w-full pt-1">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart
                    layout="vertical"
                    data={shapData}
                    margin={{ top: 0, right: 15, left: 110, bottom: 0 }}
                  >
                    <XAxis type="number" stroke="#000000" fontSize={10} tickFormatter={(v) => `${v > 0 ? '+' : ''}${v}%`} />
                    <YAxis dataKey="name" type="category" stroke="#000000" fontSize={10} tickLine={false} width={105} />
                    <Tooltip
                      content={({ active, payload }) => {
                        if (active && payload && payload.length) {
                          const data = payload[0].payload;
                          return (
                            <div className="bg-figma-canvas border border-figma-hairline p-2.5 rounded-md text-body-sm font-mono shadow-elev-2">
                              <p className="font-bold text-figma-ink">{data.name}</p>
                              <p className={data.contribution > 0 ? 'text-figma-ink font-bold' : 'text-figma-success font-bold'}>
                                Impact: {data.contribution > 0 ? `+${data.contribution}% Risk` : `${data.contribution}% Safe`}
                              </p>
                            </div>
                          );
                        }
                        return null;
                      }}
                    />
                    <ReferenceLine x={0} stroke="#e6e6e6" />
                    <Bar dataKey="contribution" radius={[2, 2, 2, 2]}>
                      {shapData.map((entry, index) => (
                        <Cell
                          key={`cell-${index}`}
                          fill={entry.contribution >= 0 ? '#000000' : '#1ea64a'}
                        />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>

            {/* 4. Triggered Rules Engine Breakdown */}
            <div className="bg-figma-surfaceSoft border border-figma-hairline rounded-lg p-4 space-y-1.5">
              <span className="font-bold text-figma-ink uppercase text-caption block">Triggered Rule Breaches ({transaction.triggeredRules.length})</span>
              {transaction.triggeredRules.length === 0 ? (
                <p className="text-figma-success text-body-sm font-medium">No high-risk rule breaches detected.</p>
              ) : (
                <div className="space-y-1.5">
                  {transaction.triggeredRules.map((rule) => (
                    <div key={rule.id} className="p-2.5 rounded-lg bg-figma-canvas border border-figma-hairline text-body-sm">
                      <div className="flex items-center justify-between">
                        <span className="font-bold text-figma-ink font-mono">[{rule.code}] {rule.name}</span>
                        <span className={`px-2 py-0.5 rounded-pill text-caption font-bold uppercase font-mono ${severityBadgeClass(rule.severity)}`}>
                          {rule.severity}
                        </span>
                      </div>
                      <p className="text-caption font-sans mt-0.5 normal-case">{rule.description}</p>
                    </div>
                  ))}
                </div>
              )}
            </div>

          </div>

          {/* Drawer Footer Actions */}
          <div className="p-4 border-t border-figma-hairline bg-figma-surfaceSoft flex items-center justify-between gap-3">
            <button
              onClick={() => handleDecision('APPROVE')}
              className="flex-1 flex items-center justify-center space-x-1.5 py-2.5 rounded-pill bg-figma-blockMint text-figma-success font-medium transition-opacity hover:opacity-80"
            >
              <CheckCircle2 className="w-4 h-4" />
              <span>Approve</span>
            </button>

            <button
              onClick={() => handleDecision('ESCALATE_L2')}
              className="flex-1 flex items-center justify-center space-x-1.5 py-2.5 rounded-pill bg-figma-blockCream text-figma-ink font-medium transition-opacity hover:opacity-80"
            >
              <CornerUpRight className="w-4 h-4" />
              <span>Escalate L2</span>
            </button>

            <button
              onClick={() => handleDecision('CONFIRM_FRAUD_FREEZE')}
              className="flex-1 flex items-center justify-center space-x-1.5 py-2.5 rounded-pill bg-figma-accentMagenta text-figma-onPrimary font-medium transition-opacity hover:opacity-80"
            >
              <AlertOctagon className="w-4 h-4" />
              <span>Confirm & Freeze</span>
            </button>
          </div>

        </motion.div>
      </div>
    </AnimatePresence>
  );
}
