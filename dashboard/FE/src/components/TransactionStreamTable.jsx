import React, { useState } from 'react';
import { Search, Eye } from 'lucide-react';

export default function TransactionStreamTable({ transactions, onSelectTransaction, isStreaming }) {
  const [searchTerm, setSearchTerm] = useState('');
  const [riskFilter, setRiskFilter] = useState('ALL');
  const [statusFilter, setStatusFilter] = useState('ALL');
  const [channelFilter, setChannelFilter] = useState('ALL');
  const [minAmount, setMinAmount] = useState('');
  const [maxAmount, setMaxAmount] = useState('');

  // Multi-dimensional filtering logic
  const filteredTx = transactions.filter(tx => {
    const term = searchTerm.toLowerCase();
    const matchesSearch =
      tx.caseId.toLowerCase().includes(term) ||
      tx.txId.toLowerCase().includes(term) ||
      tx.maskedAccountId.toLowerCase().includes(term) ||
      tx.merchant.toLowerCase().includes(term) ||
      tx.location.toLowerCase().includes(term);

    const matchesRisk = riskFilter === 'ALL' || tx.riskTier === riskFilter;
    const matchesStatus = statusFilter === 'ALL' || tx.status.toUpperCase() === statusFilter;
    const matchesChannel = channelFilter === 'ALL' || tx.channel === channelFilter;

    const amountVal = tx.amount;
    const matchesMin = minAmount === '' || amountVal >= parseFloat(minAmount);
    const matchesMax = maxAmount === '' || amountVal <= parseFloat(maxAmount);

    return matchesSearch && matchesRisk && matchesStatus && matchesChannel && matchesMin && matchesMax;
  });

  const tierPillClass = (tier, active) => {
    if (!active) return 'text-figma-ink hover:bg-figma-surfaceSoft';
    if (tier === 'CRITICAL') return 'bg-figma-blockNavy text-figma-inverseInk font-bold';
    if (tier === 'HIGH') return 'bg-figma-blockCoral text-figma-ink font-bold';
    if (tier === 'MEDIUM') return 'bg-figma-blockCream text-figma-ink font-bold';
    if (tier === 'LOW') return 'bg-figma-blockMint text-figma-success font-bold';
    return 'bg-figma-primary text-figma-onPrimary font-bold';
  };

  return (
    <div className="bg-figma-canvas border border-figma-hairline rounded-lg overflow-hidden flex flex-col h-full text-body-sm font-sans">

      {/* Top Filter Bar */}
      <div className="p-3.5 border-b border-figma-hairline bg-figma-surfaceSoft flex flex-col space-y-2.5">

        <div className="flex items-center justify-between">
          <div className="flex items-center space-x-2">
            <span className={`w-2.5 h-2.5 rounded-full ${isStreaming ? 'bg-figma-success' : 'bg-figma-ink'}`}></span>
            <h2 className="text-body-sm font-bold text-figma-ink uppercase tracking-wide">
              Live Queue Feed Logs <span className="font-normal font-mono normal-case">({filteredTx.length} items)</span>
            </h2>
          </div>

          <div className="relative w-64">
            <Search className="w-3.5 h-3.5 text-figma-ink absolute left-2.5 top-2.5" />
            <input
              type="text"
              placeholder="Filter by Case ID, Acc ID, Merchant..."
              value={searchTerm}
              onChange={(e) => setSearchTerm(e.target.value)}
              className="w-full bg-figma-canvas border border-figma-hairline rounded-md pl-8 pr-2 py-1.5 text-body-sm text-figma-ink focus:outline-none focus:border-figma-ink font-mono placeholder:opacity-40"
            />
          </div>
        </div>

        {/* Granular Analyst Filters */}
        <div className="flex flex-wrap items-center justify-between gap-2">

          {/* Risk Level Pills */}
          <div className="flex items-center space-x-1 bg-figma-canvas p-1 rounded-pill border border-figma-hairline font-mono">
            <span className="px-1.5 text-caption font-semibold">Tier:</span>
            {['ALL', 'LOW', 'MEDIUM', 'HIGH', 'CRITICAL'].map((tier) => (
              <button
                key={tier}
                onClick={() => setRiskFilter(tier)}
                className={`px-2.5 py-1 rounded-pill text-caption font-medium transition-colors ${tierPillClass(tier, riskFilter === tier)}`}
              >
                {tier}
              </button>
            ))}
          </div>

          {/* Payment Channel & Amount Filter */}
          <div className="flex items-center space-x-2">
            <select
              value={channelFilter}
              onChange={(e) => setChannelFilter(e.target.value)}
              className="bg-figma-canvas border border-figma-hairline text-figma-ink rounded-md px-2.5 py-1.5 text-body-sm focus:outline-none focus:border-figma-ink"
            >
              <option value="ALL">All Payment Channels</option>
              <option value="ACH Transfer">ACH Transfer</option>
              <option value="Wire / SWIFT">Wire / SWIFT</option>
              <option value="Credit Card">Credit Card</option>
              <option value="P2P (Zelle/Venmo)">P2P (Zelle/Venmo)</option>
              <option value="Crypto Gateway">Crypto Gateway</option>
            </select>

            <div className="flex items-center space-x-1 bg-figma-canvas px-2.5 py-1.5 rounded-md border border-figma-hairline font-mono">
              <span>$</span>
              <input
                type="number"
                placeholder="Min"
                value={minAmount}
                onChange={(e) => setMinAmount(e.target.value)}
                className="w-12 bg-transparent text-figma-ink outline-none"
              />
              <span className="opacity-40">-</span>
              <input
                type="number"
                placeholder="Max"
                value={maxAmount}
                onChange={(e) => setMaxAmount(e.target.value)}
                className="w-12 bg-transparent text-figma-ink outline-none"
              />
            </div>
          </div>

        </div>

      </div>

      {/* Main Stream Table */}
      <div className="flex-1 overflow-y-auto min-h-[380px]">
        <table className="w-full text-left border-collapse">
          <thead className="bg-figma-surfaceSoft text-figma-ink uppercase tracking-wider sticky top-0 z-10 border-b border-figma-hairline text-caption font-mono">
            <tr>
              <th className="py-2.5 px-3">Case ID</th>
              <th className="py-2.5 px-3">Account ID</th>
              <th className="py-2.5 px-3">Channel</th>
              <th className="py-2.5 px-3 text-center">Risk Tier</th>
              <th className="py-2.5 px-3">Decision Reason</th>
              <th className="py-2.5 px-3 text-right">Amount ($)</th>
              <th className="py-2.5 px-3 text-center">Status</th>
              <th className="py-2.5 px-3 text-right">Inspect</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-figma-hairlineSoft text-body-sm">
            {filteredTx.length === 0 ? (
              <tr>
                <td colSpan="8" className="text-center py-12 text-figma-ink font-sans opacity-50">
                  No transactions match the selected filters.
                </td>
              </tr>
            ) : (
              filteredTx.map((tx) => {
                const isCrit = tx.riskTier === 'CRITICAL';
                const isHigh = tx.riskTier === 'HIGH';
                const isMed = tx.riskTier === 'MEDIUM';

                const tierBadgeClass = isCrit
                  ? 'bg-figma-blockNavy text-figma-inverseInk'
                  : isHigh
                  ? 'bg-figma-blockCoral text-figma-ink'
                  : isMed
                  ? 'bg-figma-blockCream text-figma-ink'
                  : 'bg-figma-blockMint text-figma-success';

                return (
                  <tr
                    key={tx.caseId}
                    onClick={() => onSelectTransaction(tx)}
                    className="hover:bg-figma-surfaceSoft transition-colors cursor-pointer"
                  >
                    {/* Case ID */}
                    <td className="py-2.5 px-3 whitespace-nowrap font-mono">
                      <div className="font-bold text-figma-ink">{tx.caseId}</div>
                      <div className="text-caption">{tx.timestamp}</div>
                    </td>

                    {/* Masked Account ID */}
                    <td className="py-2.5 px-3 font-semibold text-figma-ink whitespace-nowrap font-mono">
                      {tx.maskedAccountId}
                    </td>

                    {/* Payment Channel */}
                    <td className="py-2.5 px-3 text-figma-ink whitespace-nowrap">
                      {tx.channel}
                    </td>

                    {/* Risk Tier Badge (pill) */}
                    <td className="py-2.5 px-3 text-center whitespace-nowrap font-mono">
                      <span className={`px-2.5 py-0.5 rounded-pill text-caption font-semibold ${tierBadgeClass}`}>
                        {tx.riskTier} ({tx.fraudScore}%)
                      </span>
                    </td>

                    {/* Policy Decision Reason */}
                    <td className="py-2.5 px-3 text-figma-ink max-w-xs truncate" title={tx.policyReason}>
                      {tx.policyReason}
                    </td>

                    {/* Amount */}
                    <td className="py-2.5 px-3 font-bold text-figma-ink text-right whitespace-nowrap font-mono">
                      ${tx.amount.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                    </td>

                    {/* Status Badge (pill) */}
                    <td className="py-2.5 px-3 text-center whitespace-nowrap font-mono">
                      {tx.status === 'Blocked' && (
                        <span className="px-2.5 py-0.5 rounded-pill text-caption font-bold bg-figma-blockNavy text-figma-inverseInk">
                          BLOCKED
                        </span>
                      )}
                      {tx.status === 'Challenge' && (
                        <span className="px-2.5 py-0.5 rounded-pill text-caption font-bold bg-figma-blockCream text-figma-ink">
                          CHALLENGE
                        </span>
                      )}
                      {tx.status === 'Approved' && (
                        <span className="px-2.5 py-0.5 rounded-pill text-caption font-bold bg-figma-blockMint text-figma-success">
                          APPROVED
                        </span>
                      )}
                    </td>

                    {/* Inspect Button */}
                    <td className="py-2.5 px-3 text-right whitespace-nowrap">
                      <button
                        onClick={(e) => {
                          e.stopPropagation();
                          onSelectTransaction(tx);
                        }}
                        className="inline-flex items-center space-x-1 px-2.5 py-1 rounded-pill bg-figma-canvas hover:bg-figma-surfaceSoft text-figma-ink text-body-sm border border-figma-hairline font-medium"
                      >
                        <Eye className="w-3.5 h-3.5" />
                        <span>Details</span>
                      </button>
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>

    </div>
  );
}
