import React, { useState } from 'react';
import { Search, Eye, Download } from 'lucide-react';
import { DecisionBadge, Empty } from './ui';
import { fmtNum, fmtSim, fmtTime, fmtVnd, maskAccount } from '../services/format';

const REVIEW_BADGE = {
  CONFIRM_FRAUD: { label: 'Fraud confirmed', cls: 'bg-figma-blockNavy text-figma-inverseInk' },
  MARK_LEGIT: { label: 'Legit', cls: 'bg-figma-blockMint text-figma-success' },
  ESCALATE_L2: { label: 'Escalated L2', cls: 'bg-figma-blockCoral text-figma-ink' },
};

export default function TransactionStreamTable({ alerts, capped, decision, setDecision, reviews, onSelectTransaction, isLive }) {
  const [searchTerm, setSearchTerm] = useState('');
  const [channelFilter, setChannelFilter] = useState('ALL');
  const [detectorFilter, setDetectorFilter] = useState('ALL');
  const [reviewFilter, setReviewFilter] = useState('ALL');

  const channels = [...new Set(alerts.map((a) => a.channel))].sort();
  const detectors = [...new Set(alerts.map((a) => a.detector))].sort();

  const filtered = alerts.filter((tx) => {
    const term = searchTerm.trim().toLowerCase();
    const matchesSearch = !term
      || tx.tx_id.toLowerCase().includes(term)
      || tx.source_account_id.toLowerCase().includes(term)
      || tx.target_account_id.toLowerCase().includes(term);
    const reviewed = Boolean(reviews[tx.tx_id]);
    return matchesSearch
      && (channelFilter === 'ALL' || tx.channel === channelFilter)
      && (detectorFilter === 'ALL' || tx.detector === detectorFilter)
      && (reviewFilter === 'ALL' || (reviewFilter === 'OPEN' ? !reviewed : reviewed));
  });

  const exportCsv = () => {
    if (filtered.length === 0) return;
    const headers = ['tx_id', 'event_time', 'source_account_id', 'target_account_id', 'amount_vnd', 'decision', 'detector', 'channel', 'payment_method', 'latency_ms', 'review'];
    const rows = filtered.map((t) => [t.tx_id, t.event_time, t.source_account_id, t.target_account_id, t.amount, t.decision, `"${t.detector}"`, t.channel, t.payment_method, t.latency_ms, reviews[t.tx_id]?.action || '']);
    const blob = new Blob([[headers.join(','), ...rows.map((r) => r.join(','))].join('\n')], { type: 'text/csv' });
    const link = document.createElement('a');
    link.href = URL.createObjectURL(blob);
    link.download = `fraud_alert_queue_${Date.now()}.csv`;
    link.click();
    URL.revokeObjectURL(link.href);
  };

  const pill = (active) => (active ? 'bg-figma-primary text-figma-onPrimary font-bold' : 'text-figma-ink hover:bg-figma-surfaceSoft');

  return (
    <div className="bg-figma-canvas border border-figma-hairline rounded-lg overflow-hidden flex flex-col h-full text-body-sm font-sans">

      <div className="p-3.5 border-b border-figma-hairline bg-figma-surfaceSoft flex flex-col space-y-2.5">
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-center space-x-2">
            <span className={`w-2.5 h-2.5 rounded-full ${isLive ? 'bg-figma-success animate-pulse' : 'bg-figma-ink'}`} />
            <h2 className="text-body-sm font-bold text-figma-ink uppercase tracking-wide">
              Alert Queue <span className="font-normal font-mono normal-case">
                ({fmtNum(filtered.length)} of {capped ? `latest ${fmtNum(alerts.length)} — narrow the time window to see older` : fmtNum(alerts.length)})
              </span>
            </h2>
          </div>

          <div className="flex items-center space-x-2">
            <div className="relative w-72">
              <Search className="w-3.5 h-3.5 text-figma-ink absolute left-2.5 top-2.5" />
              <input
                type="text"
                placeholder="Search tx id or account id…"
                value={searchTerm}
                onChange={(e) => setSearchTerm(e.target.value)}
                className="w-full bg-figma-canvas border border-figma-hairline rounded-md pl-8 pr-2 py-1.5 text-body-sm text-figma-ink focus:outline-none focus:border-figma-ink font-mono placeholder:opacity-40"
              />
            </div>
            <button
              onClick={exportCsv}
              className="flex items-center space-x-1.5 px-3 py-1.5 rounded-pill bg-figma-canvas hover:bg-figma-hairlineSoft border border-figma-hairline font-medium"
            >
              <Download className="w-3.5 h-3.5" />
              <span>CSV</span>
            </button>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div className="flex items-center space-x-1 bg-figma-canvas p-1 rounded-pill border border-figma-hairline font-mono">
            <span className="px-1.5 text-caption font-semibold">Decision:</span>
            {['', 'ALERT', 'BLOCK'].map((d) => (
              <button key={d || 'ALL'} onClick={() => setDecision(d)} className={`px-2.5 py-1 rounded-pill text-caption transition-colors ${pill(decision === d)}`}>
                {d || 'ALL'}
              </button>
            ))}
          </div>

          <div className="flex items-center space-x-1 bg-figma-canvas p-1 rounded-pill border border-figma-hairline font-mono">
            <span className="px-1.5 text-caption font-semibold">Review:</span>
            {['ALL', 'OPEN', 'REVIEWED'].map((r) => (
              <button key={r} onClick={() => setReviewFilter(r)} className={`px-2.5 py-1 rounded-pill text-caption transition-colors ${pill(reviewFilter === r)}`}>
                {r}
              </button>
            ))}
          </div>

          <select value={detectorFilter} onChange={(e) => setDetectorFilter(e.target.value)}
            className="bg-figma-canvas border border-figma-hairline rounded-md px-2.5 py-1.5 text-body-sm focus:outline-none focus:border-figma-ink">
            <option value="ALL">All detectors</option>
            {detectors.map((d) => <option key={d} value={d}>{d}</option>)}
          </select>

          <select value={channelFilter} onChange={(e) => setChannelFilter(e.target.value)}
            className="bg-figma-canvas border border-figma-hairline rounded-md px-2.5 py-1.5 text-body-sm focus:outline-none focus:border-figma-ink">
            <option value="ALL">All channels</option>
            {channels.map((c) => <option key={c} value={c}>{c}</option>)}
          </select>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto max-h-[640px] min-h-[380px]">
        <table className="w-full text-left border-collapse">
          <thead className="bg-figma-surfaceSoft text-figma-ink uppercase tracking-wider sticky top-0 z-10 border-b border-figma-hairline text-caption font-mono">
            <tr>
              <th className="py-2.5 px-3">Transaction</th>
              <th className="py-2.5 px-3">From → To</th>
              <th className="py-2.5 px-3">Channel</th>
              <th className="py-2.5 px-3">Reason</th>
              <th className="py-2.5 px-3 text-right">Amount</th>
              <th className="py-2.5 px-3 text-center">Decision</th>
              <th className="py-2.5 px-3 text-center">Review</th>
              <th className="py-2.5 px-3 text-right">Inspect</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-figma-hairlineSoft text-body-sm">
            {filtered.length === 0 ? (
              <tr><td colSpan="8"><Empty>No flagged transactions match the selected filters.</Empty></td></tr>
            ) : filtered.map((tx) => {
              const review = reviews[tx.tx_id] && REVIEW_BADGE[reviews[tx.tx_id].action];
              return (
                <tr key={tx.tx_id} onClick={() => onSelectTransaction(tx)} className="hover:bg-figma-surfaceSoft transition-colors cursor-pointer">
                  <td className="py-2.5 px-3 whitespace-nowrap font-mono">
                    <div className="font-bold text-figma-ink">{tx.tx_id.slice(0, 15)}…</div>
                    <div className="text-caption" title={`received ${fmtTime(tx.produced_at)} (real time)`}>
                      {fmtSim(tx.event_time)} sim · {tx.latency_ms} ms
                    </div>
                  </td>
                  <td className="py-2.5 px-3 whitespace-nowrap font-mono">
                    <div className="font-semibold">{maskAccount(tx.source_account_id)}</div>
                    <div className="text-caption">→ {maskAccount(tx.target_account_id)}</div>
                  </td>
                  <td className="py-2.5 px-3 whitespace-nowrap">
                    <div>{tx.channel}</div>
                    <div className="text-caption">{tx.payment_method}</div>
                  </td>
                  <td className="py-2.5 px-3 whitespace-nowrap font-mono">
                    <span className={`px-2 py-0.5 rounded-pill text-caption font-semibold ${tx.detector.startsWith('CEP') ? 'bg-figma-blockLilac' : 'bg-figma-blockCoral'}`}>
                      {tx.cep_pattern || tx.rule_hit}
                    </span>
                  </td>
                  <td className="py-2.5 px-3 font-bold text-right whitespace-nowrap font-mono">{fmtVnd(tx.amount)}</td>
                  <td className="py-2.5 px-3 text-center whitespace-nowrap"><DecisionBadge decision={tx.decision} /></td>
                  <td className="py-2.5 px-3 text-center whitespace-nowrap font-mono">
                    {review
                      ? <span className={`px-2.5 py-0.5 rounded-pill text-caption font-bold ${review.cls}`}>{review.label}</span>
                      : <span className="text-caption opacity-50">open</span>}
                  </td>
                  <td className="py-2.5 px-3 text-right whitespace-nowrap">
                    <button
                      onClick={(e) => { e.stopPropagation(); onSelectTransaction(tx); }}
                      className="inline-flex items-center space-x-1 px-2.5 py-1 rounded-pill bg-figma-canvas hover:bg-figma-surfaceSoft text-figma-ink border border-figma-hairline font-medium"
                    >
                      <Eye className="w-3.5 h-3.5" />
                      <span>Details</span>
                    </button>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}
