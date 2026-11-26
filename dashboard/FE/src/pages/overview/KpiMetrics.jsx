import React from 'react';
import { Activity, ShieldAlert, Inbox, Target, Percent, DatabaseZap } from 'lucide-react';
import { StatCard, Delta } from '../../components/ui';
import { change, fmtNum, fmtVnd, pct } from '../../lib/format';

export default function KpiMetrics({ overview }) {
  const { current: cur, previous: prev, quality: q, unscored } = overview;
  const fdr = pct(q.fraud_caught, q.fraud_total);
  const fpr = pct(q.false_positives, q.legit_total, 2);

  return (
    <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3 font-sans">
      <StatCard
        label="Transactions"
        icon={Activity}
        value={fmtNum(cur.total)}
        sub={<>{fmtVnd(cur.total_amount)} · <Delta value={change(cur.total, prev?.total)} /></>}
      />
      <StatCard
        tone="navy"
        label="Money Blocked"
        icon={ShieldAlert}
        value={fmtVnd(cur.blocked_amount)}
        sub={<>{fmtNum(cur.blocked)} tx blocked · {pct(cur.blocked, cur.total)}%</>}
      />
      <StatCard
        tone="cream"
        label="Alerts To Review"
        icon={Inbox}
        value={fmtNum(cur.alerts)}
        sub={<>{fmtVnd(cur.alert_amount)} on hold</>}
      />
      <StatCard
        label="Fraud Catch Rate"
        icon={Target}
        value={`${fdr}%`}
        valueClass={Number(fdr) >= 95 ? 'text-figma-success' : 'text-figma-accentMagenta'}
        sub={<>{fmtNum(q.fraud_total - q.fraud_caught)} missed · {fmtVnd(q.fraud_missed_amount)}</>}
      />
      <StatCard
        label="False Positive Rate"
        icon={Percent}
        value={`${fpr}%`}
        valueClass={Number(fpr) <= 1 ? 'text-figma-success' : 'text-figma-accentMagenta'}
        sub={<>{fmtNum(q.false_positives)} legit tx stopped</>}
      />
      <StatCard
        tone={unscored.unscored > 0 ? 'pink' : undefined}
        label="Unscored (DLQ)"
        icon={DatabaseZap}
        value={fmtNum(unscored.unscored)}
        sub={<>{fmtNum(unscored.failed)} failed · {fmtNum(unscored.recovered)} recovered</>}
      />
    </div>
  );
}
