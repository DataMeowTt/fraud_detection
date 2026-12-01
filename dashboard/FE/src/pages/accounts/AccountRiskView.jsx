import React from 'react';
import { UserX, Landmark, HandCoins, ShieldX } from 'lucide-react';
import { Card, Empty, ErrorBanner, Loading, StatCard } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtNum, fmtSim, fmtVnd, maskAccount } from '../../lib/format';

const Th = ({ children, right }) => <th className={`py-2.5 px-3 ${right ? 'text-right' : ''}`}>{children}</th>;

function Flags({ isMule, isBlacklisted, source }) {
  return (
    <span className="space-x-1">
      {isMule && <span className="px-2 py-0.5 rounded-pill text-caption font-bold bg-figma-blockNavy text-figma-inverseInk">MULE</span>}
      {Boolean(isBlacklisted) && <span className="px-2 py-0.5 rounded-pill text-caption font-bold bg-figma-accentMagenta text-figma-inverseInk">BL · {source}</span>}
    </span>
  );
}

export default function AccountRiskView({ windowMinutes, refreshMs, onUpdated }) {
  const { data, error } = useApi('/accounts/risk', { minutes: windowMinutes }, refreshMs);
  React.useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  const { sources, receivers } = data;
  const leaked = receivers.reduce((s, r) => s + r.received_amount, 0);
  const stopped = receivers.reduce((s, r) => s + r.stopped_amount, 0);
  const leakedTo = receivers.filter((r) => r.got_through > 0).length;

  return (
    <div className="space-y-4">
      <ErrorBanner error={error} />

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <StatCard label="Risky Senders" icon={UserX} value={fmtNum(sources.length)} sub="top accounts with flagged transfers" />
        <StatCard tone="pink" label="Money Reached Mules" icon={HandCoins} value={fmtVnd(leaked)} sub={`${fmtNum(leakedTo)} mule / blacklisted accounts paid`} />
        <StatCard tone="navy" label="Stopped Before Mules" icon={ShieldX} value={fmtVnd(stopped)} sub="transfers to mule / blacklisted accounts blocked" />
        <StatCard label="Risky Receivers" icon={Landmark} value={fmtNum(receivers.length)} sub="mule or blacklisted, top 15" />
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        <Card title="Top Flagged Senders" icon={UserX} subtitle="Accounts whose outgoing transfers were alerted or blocked most often — candidates for account freeze or KYC refresh.">
          {sources.length === 0 ? <Empty /> : (
            <div className="overflow-x-auto">
            <table className="w-full text-left text-body-sm">
              <thead className="bg-figma-surfaceSoft uppercase tracking-wider border-b border-figma-hairline text-caption font-mono">
                <tr><Th>Account</Th><Th right>Flagged</Th><Th right>Amount</Th><Th>Detectors</Th><Th>Profile</Th><Th right>Last (sim)</Th></tr>
              </thead>
              <tbody className="divide-y divide-figma-hairlineSoft font-mono">
                {sources.map((s) => (
                  <tr key={s.account_id} className="hover:bg-figma-surfaceSoft">
                    <td className="py-2 px-3 font-bold whitespace-nowrap">{maskAccount(s.account_id)}</td>
                    <td className="py-2 px-3 text-right whitespace-nowrap">{fmtNum(s.flagged)} <span className="text-caption">({fmtNum(s.blocked)} blk)</span></td>
                    <td className="py-2 px-3 text-right whitespace-nowrap">{fmtVnd(s.flagged_amount)}</td>
                    {/* 'CEP · X' / 'RULE · X' -> X; a label without a prefix (ML/AI) as is */}
                    <td className="py-2 px-3 text-caption">{s.detectors.map((d) => d.split(' · ').pop()).join(', ')}</td>
                    <td className="py-2 px-3 text-caption whitespace-nowrap">{s.persona || '—'} · {s.kyc_status || '—'}</td>
                    <td className="py-2 px-3 text-right text-caption whitespace-nowrap">{fmtSim(s.last_flagged)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            </div>
          )}
        </Card>

        <Card title="Blacklisted Receivers" icon={Landmark} subtitle="Money flowing into blacklisted mule accounts (BL_ACC_xxxxx). Anything in “Got through” reached the fraudster.">
          {receivers.length === 0 ? <Empty>No transfers to blacklisted accounts in this window.</Empty> : (
            <table className="w-full text-left text-body-sm">
              <thead className="bg-figma-surfaceSoft uppercase tracking-wider border-b border-figma-hairline text-caption font-mono">
                <tr><Th>Account</Th><Th>Flags</Th><Th right>Attempts</Th><Th right>Got through</Th><Th right>Received</Th><Th right>Senders</Th></tr>
              </thead>
              <tbody className="divide-y divide-figma-hairlineSoft font-mono">
                {receivers.map((r) => (
                  <tr key={r.account_id} className="hover:bg-figma-surfaceSoft">
                    <td className="py-2 px-3 font-bold whitespace-nowrap">{maskAccount(r.account_id)}</td>
                    <td className="py-2 px-3 whitespace-nowrap"><Flags isBlacklisted={r.is_blacklisted} /></td>
                    <td className="py-2 px-3 text-right">{fmtNum(r.attempts)}</td>
                    <td className={`py-2 px-3 text-right ${r.got_through ? 'text-figma-accentMagenta font-bold' : ''}`}>{fmtNum(r.got_through)}</td>
                    <td className={`py-2 px-3 text-right whitespace-nowrap ${r.received_amount ? 'text-figma-accentMagenta font-bold' : ''}`}>{r.received_amount ? fmtVnd(r.received_amount) : '—'}</td>
                    <td className="py-2 px-3 text-right">{fmtNum(r.senders)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </Card>
      </div>
    </div>
  );
}
