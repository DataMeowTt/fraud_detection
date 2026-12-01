import React, { useState } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import { X, ShieldAlert, Eye, EyeOff, User, History, Crosshair, CheckCircle2, AlertOctagon, CornerUpRight, FlaskConical } from 'lucide-react';
import { DecisionBadge, ErrorBanner, Loading } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtNum, fmtSim, fmtTime, fmtVnd, maskAccount } from '../../lib/format';

const WHY = {
  'RULE · HIGH_AMOUNT_SINGLE': 'Amount is above the hard limit (1B VND) — blocked outright.',
  'RULE · JAILBROKEN_DEVICE': 'Sent from a jailbroken / rooted device — blocked outright, the device may be controlled by malware.',
  'RULE · SHORT_SESSION': 'The whole session took under 7 seconds — typical of a script or bot, not a person.',
  'RULE · NEW_DEVICE': 'First transaction from a device this account has never used — possible account takeover.',
  'CEP · BLACKLISTED_TARGET': 'The receiver is a known mule account (BL_ACC_xxxxx) — every transfer to it is blocked.',
  'CEP · IMPOSSIBLE_TRAVEL': 'This location is too far from the previous transaction to be reached in the elapsed time.',
  'CEP · RAPID_FANOUT': 'Several transfers of 50M–300M VND within two minutes — typical of draining an account to mules.',
  'CEP · BRUTE_FORCE': '3+ failed logins / PINs, then a transfer of ≥ 20M VND.',
};

const ACTIONS = [
  { action: 'CONFIRM_FRAUD', label: 'Confirm Fraud', icon: AlertOctagon, cls: 'bg-figma-blockNavy text-figma-inverseInk' },
  { action: 'ESCALATE_L2', label: 'Escalate to L2', icon: CornerUpRight, cls: 'bg-figma-blockCoral text-figma-ink' },
  { action: 'MARK_LEGIT', label: 'Mark Legitimate', icon: CheckCircle2, cls: 'bg-figma-blockMint text-figma-success' },
];

function distanceKm(lat1, lon1, lat2, lon2) {
  const rad = (d) => (d * Math.PI) / 180;
  const a = Math.sin(rad(lat2 - lat1) / 2) ** 2
    + Math.cos(rad(lat1)) * Math.cos(rad(lat2)) * Math.sin(rad(lon2 - lon1) / 2) ** 2;
  return 6371 * 2 * Math.asin(Math.sqrt(a));
}

function Field({ label, children, warn }) {
  return (
    <div>
      <div className="text-caption uppercase">{label}</div>
      <div className={`font-mono font-semibold ${warn ? 'text-figma-accentMagenta' : 'text-figma-ink'}`}>{children}</div>
    </div>
  );
}

function AccountPanel({ title, account, id, unmasked }) {
  return (
    <div className="bg-figma-surfaceSoft border border-figma-hairline rounded-lg p-3.5 space-y-2">
      <div className="flex items-center justify-between">
        <span className="text-caption uppercase font-semibold">{title}</span>
        <span className="font-mono font-bold">{unmasked ? id : maskAccount(id)}</span>
      </div>
      {account?.is_blacklisted && <span className="px-2 py-0.5 rounded-pill text-caption font-bold bg-figma-accentMagenta text-figma-inverseInk">BLACKLISTED MULE</span>}
      {!account?.persona ? <div className="text-caption opacity-60">Account not found in the account pool.</div> : (
        <>
          <div className="flex flex-wrap gap-1.5">
            <span className="px-2 py-0.5 rounded-pill text-caption font-bold bg-figma-canvas border border-figma-hairline">{account.persona}</span>
            <span className={`px-2 py-0.5 rounded-pill text-caption font-bold ${account.kyc_status === 'VERIFIED' ? 'bg-figma-blockMint text-figma-success' : 'bg-figma-blockCream'}`}>KYC {account.kyc_status}</span>
          </div>
          <div className="grid grid-cols-3 gap-2">
            <Field label="Account age">{fmtNum(account.account_age)} days</Field>
            <Field label="Avg amount (7d)">{fmtVnd(account.avg_amount_7d)}</Field>
            <Field label="Familiar accounts">{fmtNum(account.familiar_accounts)}</Field>
          </div>
        </>
      )}
    </div>
  );
}

export default function InvestigationDrawer({ alert, review, onClose, onReview, onLogAudit }) {
  // produced_at narrows the files Athena reads; with the rest the API runs its three lookups at once
  const { data, error } = useApi(`/transactions/${alert.tx_id}`, {
    produced_at: alert.produced_at, event_time: alert.event_time,
    source: alert.source_account_id, target: alert.target_account_id,
  });
  const [unmasked, setUnmasked] = useState(false);

  const togglePii = () => {
    if (!unmasked) {
      onLogAudit({
        eventType: 'PII_UNMASK_ACCESS',
        caseId: alert.tx_id,
        details: `Analyst unmasked account ids ${alert.source_account_id} → ${alert.target_account_id}`,
        timestamp: new Date().toISOString(),
      });
    }
    setUnmasked(!unmasked);
  };

  const decide = (action) => {
    onReview(alert.tx_id, action);
    onLogAudit({
      eventType: 'ANALYST_DECISION',
      caseId: alert.tx_id,
      details: `Analyst set '${action}' on ${alert.decision} transaction (${alert.detector})`,
      timestamp: new Date().toISOString(),
    });
    onClose();
  };

  const tx = data?.transaction;
  const src = data?.source_account;
  const awayKm = tx && src ? distanceKm(src.home_lat, src.home_lon, tx.gps_lat, tx.gps_lon) : null;
  const amountMultiple = tx && src?.avg_amount_7d ? tx.amount / src.avg_amount_7d : null;

  return (
    <AnimatePresence>
      <div className="fixed inset-0 z-50 flex justify-end bg-figma-scrim">
        <div className="absolute inset-0" onClick={onClose} />

        <motion.div
          initial={{ x: '100%' }}
          animate={{ x: 0 }}
          exit={{ x: '100%' }}
          transition={{ type: 'spring', damping: 25, stiffness: 280 }}
          className="relative z-10 w-full max-w-2xl bg-figma-canvas border-l border-figma-hairline h-full shadow-elev-3 flex flex-col text-figma-ink font-sans text-body-sm overflow-hidden"
        >
          <div className="px-5 py-4 border-b border-figma-hairline bg-figma-surfaceSoft flex items-center justify-between">
            <div className="flex items-center space-x-3 min-w-0">
              <div className="p-2 rounded-full bg-figma-canvas border border-figma-hairline">
                <ShieldAlert className="w-4 h-4" />
              </div>
              <div className="min-w-0">
                <div className="flex items-center space-x-2">
                  <h2 className="text-body font-bold font-mono truncate">{alert.tx_id}</h2>
                  <DecisionBadge decision={alert.decision} />
                </div>
                <p className="text-caption font-mono mt-0.5">
                  {alert.detector} · {fmtSim(alert.event_time)} sim · received {fmtTime(alert.produced_at)}, decided in {alert.latency_ms} ms
                </p>
              </div>
            </div>
            <button onClick={onClose} className="w-9 h-9 shrink-0 flex items-center justify-center rounded-full bg-figma-canvas hover:bg-figma-hairlineSoft border border-figma-hairline">
              <X className="w-4 h-4" />
            </button>
          </div>

          <div className="p-5 overflow-y-auto space-y-4 flex-1">
            <ErrorBanner error={error} />
            {!data ? (!error && <Loading />) : (
              <>
                <div className={`rounded-lg p-4 space-y-1 ${tx.decision === 'BLOCK' ? 'bg-figma-blockNavy text-figma-inverseInk' : 'bg-figma-blockCream'}`}>
                  <div className="text-caption uppercase font-semibold opacity-80">Why it was flagged</div>
                  <div className="font-bold">{tx.cep_pattern || tx.rule_hit}</div>
                  <p className="leading-relaxed">{WHY[tx.detector] || 'Flagged by a rule in the broadcast rule set.'}</p>
                </div>

                <div className="bg-figma-surfaceSoft border border-figma-hairline rounded-lg p-4 space-y-3">
                  <div className="flex items-center space-x-1.5 border-b border-figma-hairlineSoft pb-2">
                    <Crosshair className="w-4 h-4" />
                    <span className="font-semibold uppercase text-caption">Transaction signals</span>
                  </div>
                  <div className="grid grid-cols-3 gap-3">
                    <Field label="Amount" warn={amountMultiple > 10}>{fmtVnd(tx.amount)}</Field>
                    <Field label="vs. sender average" warn={amountMultiple > 10}>{amountMultiple ? `${amountMultiple.toFixed(1)}×` : '—'}</Field>
                    <Field label="Type · channel">{tx.txn_type} · {tx.channel} · {tx.counterparty_type}</Field>
                    <Field label="Distance from home" warn={awayKm > 100}>{awayKm === null ? '—' : `${fmtNum(Math.round(awayKm))} km`}</Field>
                    <Field label="GPS">{tx.gps_lat?.toFixed(3)}, {tx.gps_lon?.toFixed(3)}</Field>
                    <Field label="IP prefix" warn={src && tx.ip_prefix !== src.home_ip_prefix}>{unmasked ? tx.ip_prefix : tx.ip_prefix?.replace(/\.\d+$/, '.***')}</Field>
                    <Field label="Device" warn={tx.is_new_device}>{tx.is_new_device ? 'New device' : 'Known device'}</Field>
                    <Field label="Jailbroken" warn={tx.is_jailbroken}>{tx.is_jailbroken ? 'Yes' : 'No'}</Field>
                    <Field label="Failed login · PIN" warn={tx.failed_login_count >= 3 || tx.failed_pin_count >= 3}>{tx.failed_login_count} · {tx.failed_pin_count}</Field>
                    <Field label="Session" warn={tx.session_duration < 7}>{tx.session_duration?.toFixed(1)} s</Field>
                    {tx.mcc && <Field label="Merchant · MCC" warn={tx.mcc === '7995'}>{tx.merchant_id} · {tx.mcc}</Field>}
                  </div>
                </div>

                <div className="space-y-2">
                  <div className="flex items-center justify-between">
                    <div className="flex items-center space-x-1.5">
                      <User className="w-4 h-4" />
                      <span className="font-semibold uppercase text-caption">Accounts</span>
                    </div>
                    <button onClick={togglePii} className="flex items-center space-x-1.5 px-3 py-1 rounded-pill bg-figma-canvas hover:bg-figma-surfaceSoft border border-figma-hairline text-caption font-medium">
                      {unmasked ? <EyeOff className="w-3.5 h-3.5" /> : <Eye className="w-3.5 h-3.5" />}
                      <span>{unmasked ? 'Mask PII' : 'Unmask PII (audited)'}</span>
                    </button>
                  </div>
                  <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                    <AccountPanel title="Sender" account={data.source_account} id={tx.source_account_id} unmasked={unmasked} />
                    <AccountPanel title="Receiver" account={data.target_account} id={tx.target_account_id} unmasked={unmasked} />
                  </div>
                </div>

                <div className="bg-figma-canvas border border-figma-hairline rounded-lg overflow-hidden">
                  <div className="flex items-center space-x-1.5 px-4 py-2.5 bg-figma-surfaceSoft border-b border-figma-hairline">
                    <History className="w-4 h-4" />
                    <span className="font-semibold uppercase text-caption">Sender's last {data.source_history.length} transactions</span>
                  </div>
                  <table className="w-full font-mono text-caption">
                    <tbody className="divide-y divide-figma-hairlineSoft">
                      {data.source_history.map((h) => (
                        <tr key={h.tx_id} className={h.tx_id === tx.tx_id ? 'bg-figma-blockLime/50' : ''}>
                          <td className="py-1.5 px-4 whitespace-nowrap">{fmtSim(h.event_time)}</td>
                          <td className="py-1.5">→ {unmasked ? h.target_account_id : maskAccount(h.target_account_id)}</td>
                          <td className="py-1.5">{h.channel}</td>
                          <td className="py-1.5 text-right font-bold">{fmtVnd(h.amount)}</td>
                          <td className="py-1.5 px-4 text-right"><DecisionBadge decision={h.decision} /></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>

                <div className="flex items-start space-x-2 border border-dashed border-figma-hairline rounded-lg px-4 py-3">
                  <FlaskConical className="w-4 h-4 mt-0.5 shrink-0" />
                  <div>
                    <div className="text-caption uppercase font-semibold">Ground truth (simulation label)</div>
                    <div className="font-mono">
                      {tx.is_fraud ? <span className="text-figma-accentMagenta font-bold">FRAUD · {tx.fraud_pattern}</span> : <span className="text-figma-success font-bold">LEGITIMATE — false positive</span>}
                    </div>
                  </div>
                </div>
              </>
            )}
          </div>

          <div className="px-5 py-3.5 border-t border-figma-hairline bg-figma-surfaceSoft flex items-center justify-between gap-2">
            <span className="text-caption font-mono">{review ? `Reviewed: ${review.action}` : 'Not reviewed yet'}</span>
            <div className="flex items-center gap-2">
              {ACTIONS.map(({ action, label, icon: Icon, cls }) => (
                <button key={action} onClick={() => decide(action)}
                  className={`flex items-center space-x-1.5 px-3.5 py-2 rounded-pill font-medium transition-opacity hover:opacity-80 ${cls}`}>
                  <Icon className="w-3.5 h-3.5" />
                  <span>{label}</span>
                </button>
              ))}
            </div>
          </div>
        </motion.div>
      </div>
    </AnimatePresence>
  );
}
