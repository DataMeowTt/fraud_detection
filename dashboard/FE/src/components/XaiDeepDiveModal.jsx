import React from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import { X, ShieldAlert, ShieldCheck, AlertTriangle, Cpu, MapPin, Laptop, Globe, Clock, Layers, ArrowUpRight, CheckCircle2, AlertOctagon } from 'lucide-react';
import { ResponsiveContainer, BarChart, Bar, XAxis, YAxis, Tooltip, Cell, ReferenceLine } from 'recharts';

export default function XaiDeepDiveModal({ transaction, onClose }) {
  if (!transaction) return null;

  const isBlocked = transaction.status === 'Blocked';
  const isChallenge = transaction.status === 'Challenge';
  const isApproved = transaction.status === 'Approved';

  // Format data for SHAP Feature Importance chart
  const shapData = transaction.featureImportance.map(item => ({
    name: item.feature,
    contribution: item.contribution,
    description: item.description,
  }));

  return (
    <AnimatePresence>
      <div className="fixed inset-0 z-50 flex items-center justify-center p-4 bg-slate-950/80 backdrop-blur-md overflow-y-auto">
        <motion.div
          initial={{ opacity: 0, scale: 0.95, y: 15 }}
          animate={{ opacity: 1, scale: 1, y: 0 }}
          exit={{ opacity: 0, scale: 0.95, y: 15 }}
          transition={{ duration: 0.2 }}
          className="bg-soc-card border border-soc-border rounded-2xl shadow-2xl w-full max-w-4xl max-h-[90vh] flex flex-col overflow-hidden text-slate-100"
        >
          {/* Modal Header */}
          <div className="px-6 py-4 border-b border-soc-border bg-slate-900/80 flex items-center justify-between">
            <div className="flex items-center space-x-3">
              <div className="p-2 rounded-lg bg-slate-800 border border-slate-700">
                <Cpu className="w-6 h-6 text-soc-accent" />
              </div>
              <div>
                <div className="flex items-center space-x-3">
                  <h2 className="text-lg font-bold font-mono text-white">
                    XAI Deep Dive: <span className="text-soc-accent">{transaction.txId}</span>
                  </h2>
                  {/* Status Tag */}
                  {isBlocked && (
                    <span className="px-3 py-0.5 rounded-full text-xs font-bold bg-red-500/20 text-red-400 border border-red-500/40 shadow-glow-blocked">
                      BLOCKED
                    </span>
                  )}
                  {isChallenge && (
                    <span className="px-3 py-0.5 rounded-full text-xs font-bold bg-amber-500/20 text-amber-400 border border-amber-500/40">
                      CHALLENGE
                    </span>
                  )}
                  {isApproved && (
                    <span className="px-3 py-0.5 rounded-full text-xs font-bold bg-emerald-500/20 text-emerald-400 border border-emerald-500/30">
                      APPROVED
                    </span>
                  )}
                </div>
                <p className="text-xs text-slate-400 font-mono">
                  Account: {transaction.accountId} | Timed at {transaction.timestamp} | Latency: {transaction.processingLatencyMs}ms
                </p>
              </div>
            </div>

            <button
              onClick={onClose}
              className="p-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-400 hover:text-white transition-colors"
            >
              <X className="w-5 h-5" />
            </button>
          </div>

          {/* Modal Body */}
          <div className="p-6 overflow-y-auto space-y-6 flex-1">
            
            {/* Top Score Gauge & Core Details Grid */}
            <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
              
              {/* Score Gauge Card */}
              <div className="bg-slate-900/80 border border-slate-800 rounded-xl p-4 flex flex-col items-center justify-center text-center relative overflow-hidden">
                <div className="text-xs text-slate-400 font-mono uppercase tracking-wider mb-2">ML Fraud Probability</div>
                
                <div className="relative flex items-center justify-center my-2">
                  <svg className="w-32 h-32">
                    <circle
                      cx="64"
                      cy="64"
                      r="52"
                      stroke="#334155"
                      strokeWidth="10"
                      fill="transparent"
                    />
                    <circle
                      cx="64"
                      cy="64"
                      r="52"
                      stroke={transaction.fraudScore >= 75 ? '#EF4444' : transaction.fraudScore >= 35 ? '#F59E0B' : '#10B981'}
                      strokeWidth="10"
                      strokeDasharray={326}
                      strokeDashoffset={326 - (326 * transaction.fraudScore) / 100}
                      strokeLinecap="round"
                      fill="transparent"
                      className="transition-all duration-1000 ease-out transform -rotate-90 origin-center"
                    />
                  </svg>
                  <div className="absolute inset-0 flex flex-col items-center justify-center">
                    <span className={`text-3xl font-extrabold font-mono ${
                      transaction.fraudScore >= 75 ? 'text-red-400' : transaction.fraudScore >= 35 ? 'text-amber-400' : 'text-emerald-400'
                    }`}>
                      {transaction.fraudScore}%
                    </span>
                    <span className="text-[10px] text-slate-400 uppercase font-mono">Risk Level</span>
                  </div>
                </div>

                <div className="text-xs font-mono font-semibold mt-1">
                  {transaction.fraudScore >= 75 ? (
                    <span className="text-red-400 bg-red-950/40 px-2.5 py-1 rounded border border-red-900">Critical Anomaly</span>
                  ) : transaction.fraudScore >= 35 ? (
                    <span className="text-amber-400 bg-amber-950/40 px-2.5 py-1 rounded border border-amber-900">Moderate Risk</span>
                  ) : (
                    <span className="text-emerald-400 bg-emerald-950/40 px-2.5 py-1 rounded border border-emerald-900">Low Risk Standard</span>
                  )}
                </div>
              </div>

              {/* Transaction Context Cards */}
              <div className="md:col-span-2 bg-slate-900/80 border border-slate-800 rounded-xl p-4 grid grid-cols-2 gap-4 font-mono text-xs">
                
                <div>
                  <span className="text-slate-400 block mb-1">Transaction Amount</span>
                  <div className="text-lg font-bold text-white">
                    ${transaction.amount.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                  </div>
                </div>

                <div>
                  <span className="text-slate-400 block mb-1">Merchant / Destination</span>
                  <div className="text-sm font-semibold text-slate-200 truncate">
                    {transaction.merchant}
                  </div>
                </div>

                <div>
                  <span className="text-slate-400 block mb-1">Location & IP</span>
                  <div className="text-xs text-slate-200 flex items-center gap-1">
                    <MapPin className="w-3.5 h-3.5 text-soc-accent shrink-0" />
                    <span className="truncate">{transaction.location}</span>
                  </div>
                  <div className="text-[11px] text-slate-400 mt-0.5">{transaction.ipAddress}</div>
                </div>

                <div>
                  <span className="text-slate-400 block mb-1">Device & Velocity</span>
                  <div className="text-xs text-slate-200 flex items-center gap-1">
                    <Laptop className="w-3.5 h-3.5 text-amber-400 shrink-0" />
                    <span className="truncate">{transaction.device}</span>
                  </div>
                  <div className="text-[11px] text-slate-400 mt-0.5">{transaction.meta.velocity10m} tx in last 10 mins</div>
                </div>

              </div>

            </div>

            {/* SHAP / LIME Feature Importance Breakdown (Horizontal Bar Chart) */}
            <div className="bg-slate-900/90 border border-slate-800 rounded-xl p-5 shadow-lg">
              <div className="flex items-center justify-between mb-3">
                <div className="flex items-center space-x-2">
                  <Layers className="w-5 h-5 text-soc-accent" />
                  <h3 className="text-sm font-bold text-white font-mono uppercase tracking-wider">
                    Explainable AI (SHAP / LIME Feature Importance)
                  </h3>
                </div>
                <div className="flex items-center space-x-4 text-xs font-mono">
                  <span className="flex items-center gap-1 text-red-400">
                    <span className="w-3 h-3 rounded bg-red-500 inline-block"></span>
                    + Fraud Risk
                  </span>
                  <span className="flex items-center gap-1 text-emerald-400">
                    <span className="w-3 h-3 rounded bg-emerald-500 inline-block"></span>
                    - Safe Factor
                  </span>
                </div>
              </div>

              <p className="text-xs text-slate-400 font-sans mb-4">
                Quantifies the impact of each feature on pushing the fraud probability higher (+) or lower (-).
              </p>

              <div className="h-64 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart
                    layout="vertical"
                    data={shapData}
                    margin={{ top: 5, right: 30, left: 140, bottom: 5 }}
                  >
                    <XAxis type="number" stroke="#64748B" fontSize={11} tickFormatter={(v) => `${v > 0 ? '+' : ''}${v}%`} />
                    <YAxis dataKey="name" type="category" stroke="#94A3B8" fontSize={11} tickLine={false} width={130} />
                    <Tooltip
                      content={({ active, payload }) => {
                        if (active && payload && payload.length) {
                          const data = payload[0].payload;
                          const val = data.contribution;
                          return (
                            <div className="bg-slate-950 border border-slate-700 p-2.5 rounded-lg text-xs font-mono shadow-xl">
                              <p className="font-bold text-white mb-1">{data.name}</p>
                              <p className={val > 0 ? 'text-red-400 font-bold' : 'text-emerald-400 font-bold'}>
                                Impact: {val > 0 ? `+${val}% Fraud Risk` : `${val}% Safe Factor`}
                              </p>
                              <p className="text-slate-400 mt-1">{data.description}</p>
                            </div>
                          );
                        }
                        return null;
                      }}
                    />
                    <ReferenceLine x={0} stroke="#475569" strokeDasharray="3 3" />
                    <Bar dataKey="contribution" radius={[4, 4, 4, 4]}>
                      {shapData.map((entry, index) => (
                        <Cell
                          key={`cell-${index}`}
                          fill={entry.contribution >= 0 ? '#EF4444' : '#10B981'}
                        />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>

            {/* Triggered Rules Engine List */}
            <div className="bg-slate-900/90 border border-slate-800 rounded-xl p-5 shadow-lg">
              <div className="flex items-center space-x-2 mb-3">
                <AlertOctagon className="w-5 h-5 text-amber-400" />
                <h3 className="text-sm font-bold text-white font-mono uppercase tracking-wider">
                  Triggered Business & Risk Rules ({transaction.triggeredRules.length})
                </h3>
              </div>

              {transaction.triggeredRules.length === 0 ? (
                <div className="flex items-center space-x-2 text-emerald-400 text-xs font-mono py-3 px-4 bg-emerald-950/20 border border-emerald-900/50 rounded-lg">
                  <CheckCircle2 className="w-4 h-4" />
                  <span>No high-risk rule violations detected for this transaction. Standard baseline checks passed.</span>
                </div>
              ) : (
                <div className="space-y-2 font-mono text-xs">
                  {transaction.triggeredRules.map((rule) => {
                    const isCrit = rule.severity === 'CRITICAL';
                    const isHigh = rule.severity === 'HIGH';

                    return (
                      <div
                        key={rule.id}
                        className={`p-3 rounded-lg border flex flex-col md:flex-row items-start md:items-center justify-between gap-2 ${
                          isCrit
                            ? 'bg-red-950/30 border-red-900 text-red-200'
                            : isHigh
                            ? 'bg-amber-950/30 border-amber-900 text-amber-200'
                            : 'bg-slate-800/60 border-slate-700 text-slate-300'
                        }`}
                      >
                        <div className="flex items-start space-x-3">
                          <span
                            className={`px-2 py-0.5 rounded text-[10px] font-bold uppercase shrink-0 mt-0.5 ${
                              isCrit
                                ? 'bg-red-500 text-white'
                                : isHigh
                                ? 'bg-amber-500 text-slate-950'
                                : 'bg-slate-700 text-slate-200'
                            }`}
                          >
                            {rule.severity}
                          </span>
                          <div>
                            <div className="font-bold flex items-center gap-2">
                              <span>[{rule.code}] {rule.name}</span>
                            </div>
                            <div className="text-[11px] text-slate-400 font-sans mt-0.5">
                              {rule.description}
                            </div>
                          </div>
                        </div>
                      </div>
                    );
                  })}
                </div>
              )}
            </div>

          </div>

          {/* Modal Footer */}
          <div className="px-6 py-3 border-t border-soc-border bg-slate-900 flex items-center justify-between text-xs font-mono">
            <span className="text-slate-400">Sentinel-XAI Rule Engine v2.4</span>
            <button
              onClick={onClose}
              className="px-4 py-1.5 rounded-lg bg-soc-accent hover:bg-blue-600 text-white font-semibold transition-colors"
            >
              Close Deep Dive
            </button>
          </div>

        </motion.div>
      </div>
    </AnimatePresence>
  );
}
