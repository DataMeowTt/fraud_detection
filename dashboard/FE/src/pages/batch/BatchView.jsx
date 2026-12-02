import React, { useEffect, useState } from 'react';
import {
  Activity, AlertTriangle, BarChart2, Clock, Database, ExternalLink, FileText, Gauge, Layers, ShieldCheck, Users,
} from 'lucide-react';
import {
  ResponsiveContainer, ComposedChart, BarChart, LineChart, Bar, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, Cell,
} from 'recharts';
import { Card, ChartTooltip, Empty, ErrorBanner, Loading, StatCard } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtNum, fmtVnd } from '../../lib/format';
import { COLORS } from '../../lib/theme';

// Batch layer output (batch/): the Gold marts of one batch day (fraud_gold.*, read through Athena by routes/batch.py)
// and the end-of-day HTML report the batch wrote to s3://<bucket>/reports/daily/<day>.html.
const LAYER_COLORS = { RULE: '#d98a66', CEP: '#8b6fd6', ML: '#1f1d3d' };
const pct = (v, digits = 1) => (v === null || v === undefined ? '—' : `${(v * 100).toFixed(digits)}%`);
const shortDay = (d) => `${d.slice(8, 10)}/${d.slice(5, 7)}`;
const PSI_ALERT = 0.25;

function DayPicker({ days, day, setDay }) {
  return (
    <div className="flex flex-wrap gap-1.5">
      {days.map((d) => (
        <button
          key={d.batch_date}
          type="button"
          onClick={() => setDay(d.batch_date)}
          title={d.headline}
          className={`px-3 py-1 rounded-pill text-caption font-mono border ${
            d.batch_date === day ? 'bg-figma-primary text-figma-onPrimary border-figma-primary font-bold' : 'border-figma-hairline hover:bg-figma-surfaceSoft'
          }`}
        >
          {shortDay(d.batch_date)}{d.has_data ? '' : ' · trống'}
        </button>
      ))}
    </div>
  );
}

function Segmented({ value, onChange, options }) {
  return (
    <div className="flex items-center space-x-1 bg-figma-surfaceSoft p-1 rounded-pill border border-figma-hairline w-fit">
      {options.map(([id, label, Icon]) => (
        <button
          key={id}
          type="button"
          onClick={() => onChange(id)}
          className={`flex items-center gap-1.5 px-3 py-1 rounded-pill text-caption ${value === id ? 'bg-figma-primary text-figma-onPrimary font-bold' : 'hover:bg-figma-canvas'}`}
        >
          <Icon className="w-3.5 h-3.5" />{label}
        </button>
      ))}
    </div>
  );
}

function Kpis({ r }) {
  return (
    <div className="grid grid-cols-2 sm:grid-cols-4 xl:grid-cols-7 gap-3">
      <StatCard label="Transactions" icon={Database} value={fmtNum(r.n_tx)} sub={`${fmtNum(r.n_fraud)} fraud (${pct(r.n_fraud / r.n_tx, 2)})`} />
      <StatCard label="Recall" icon={ShieldCheck} value={pct(r.recall)} sub="fraud caught" tone="mint" />
      <StatCard label="Precision" icon={BarChart2} value={pct(r.precision)} sub="alerts that are fraud" />
      <StatCard label="False positive rate" icon={AlertTriangle} value={pct(r.fpr, 3)} sub="legit flagged" />
      <StatCard label="Fraud blocked" icon={ShieldCheck} value={fmtVnd(r.amount_fraud_blocked)} sub="stopped by BLOCK" />
      <StatCard label="Fraud leaked" icon={AlertTriangle} value={fmtVnd(r.amount_fraud_leaked)} sub="approved fraud" tone="pink" />
      <StatCard label="Worst p99" icon={Clock} value={r.worst_p99_ms ? `${fmtNum(Math.round(r.worst_p99_ms))} ms` : '—'} sub="decision latency, SLA 1,000 ms" />
    </div>
  );
}

function Trend({ days }) {
  const data = [...days].filter((d) => d.has_data).reverse().map((d) => ({
    day: shortDay(d.batch_date), recall: d.recall * 100, precision: d.precision * 100, leaked: d.amount_fraud_leaked / 1e9,
  }));
  return (
    <Card title="Across batch days" icon={Activity} subtitle="Recall and precision of each batch day, and the fraud money that got through (billion ₫).">
      {data.length < 2 ? <Empty>Needs two batch days.</Empty> : (
        <div className="h-[240px]">
          <ResponsiveContainer width="100%" height="100%">
            <ComposedChart data={data} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
              <CartesianGrid stroke={COLORS.grid} vertical={false} />
              <XAxis dataKey="day" tick={{ fontSize: 11 }} />
              <YAxis yAxisId="pct" domain={[0, 100]} unit="%" tick={{ fontSize: 11 }} width={44} />
              <YAxis yAxisId="vnd" orientation="right" unit="B" tick={{ fontSize: 11 }} width={48} />
              <Tooltip content={<ChartTooltip valueFormatter={(v, k) => (k === 'leaked' ? `${v.toFixed(1)}B ₫` : `${v.toFixed(1)}%`)} />} />
              <Legend wrapperStyle={{ fontSize: 11 }} />
              <Bar yAxisId="vnd" dataKey="leaked" name="Fraud leaked (B ₫)" fill="#efd4d4" />
              <Line yAxisId="pct" dataKey="recall" name="Recall %" stroke="#1ea64a" strokeWidth={2} />
              <Line yAxisId="pct" dataKey="precision" name="Precision %" stroke={COLORS.ink} strokeWidth={2} />
            </ComposedChart>
          </ResponsiveContainer>
        </div>
      )}
    </Card>
  );
}

function Quality({ rows }) {
  const checks = rows.filter((r) => r.source === 'CHECK');
  const dlq = rows.filter((r) => r.source === 'DLQ');
  return (
    <Card title="Data quality" icon={Gauge} subtitle="Silver checks (an ERROR that fails stops the batch) and the day's DLQ records.">
      <table className="w-full text-body-sm">
        <tbody>
          {checks.map((r) => (
            <tr key={r.name} className="border-b border-figma-hairlineSoft">
              {/* long check names wrap at any character instead of running into the next column */}
              <td className="py-1.5 pr-3 font-mono text-caption normal-case break-all">{r.name}</td>
              <td className="py-1.5 pr-3 text-caption">{r.level}</td>
              <td className="py-1.5 pr-3 font-mono text-caption text-right whitespace-nowrap">{r.value?.toPrecision(3)} / {r.threshold ?? '–'}</td>
              <td className="py-1.5 text-right whitespace-nowrap">
                <span className={`px-2 py-0.5 rounded-pill text-caption font-bold ${r.passed ? 'bg-figma-blockMint text-figma-success' : 'bg-figma-blockPink'}`}>
                  {r.passed ? 'PASS' : 'FAIL'}
                </span>
              </td>
            </tr>
          ))}
          {dlq.map((r) => (
            <tr key={r.name} className="border-b border-figma-hairlineSoft">
              <td className="py-1.5 pr-3 font-mono text-caption normal-case break-all" colSpan={2}>DLQ · {r.name}</td>
              <td className="py-1.5 font-mono text-caption text-right whitespace-nowrap" colSpan={2}>{fmtNum(r.value)} records</td>
            </tr>
          ))}
        </tbody>
      </table>
    </Card>
  );
}

function Patterns({ rows }) {
  const data = rows.map((r) => ({ ...r, recallPct: r.recall * 100 }));
  return (
    <Card title="Recall by fraud pattern" icon={Layers} subtitle="Share of each scenario's fraud that was caught, coloured by the layer meant to catch it (Rule, CEP, ML).">
      <div className="h-[340px]">
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} layout="vertical" margin={{ top: 4, right: 16, left: 8, bottom: 0 }}>
            <CartesianGrid stroke={COLORS.grid} horizontal={false} />
            <XAxis type="number" domain={[0, 100]} unit="%" tick={{ fontSize: 11 }} />
            <YAxis type="category" dataKey="fraud_pattern" width={150} tick={{ fontSize: 10 }} />
            <Tooltip content={<ChartTooltip valueFormatter={(v) => `${v.toFixed(1)}%`} />} />
            <Bar dataKey="recallPct" name="Recall">
              {data.map((r) => <Cell key={r.fraud_pattern} fill={LAYER_COLORS[r.layer]} />)}
            </Bar>
          </BarChart>
        </ResponsiveContainer>
      </div>
      <div className="flex gap-4 justify-center text-caption mt-1">
        {Object.entries(LAYER_COLORS).map(([k, c]) => (
          <span key={k} className="flex items-center gap-1"><span className="w-2.5 h-2.5 rounded-sm" style={{ background: c }} />{k}</span>
        ))}
      </div>
    </Card>
  );
}

function Hours({ rows }) {
  const data = rows.map((r) => ({
    hour: `${String(r.sim_hour).padStart(2, '0')}h`,
    fraudRate: (r.n_fraud / r.n_tx) * 100,
    recall: (r.tp / (r.tp + r.fn)) * 100,
  }));
  return (
    <Card title="By simulated hour" icon={Clock} subtitle="When fraud happens (fraud rate) and how well each hour is covered (recall), Vietnam time.">
      <div className="h-[340px]">
        <ResponsiveContainer width="100%" height="100%">
          <ComposedChart data={data} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={COLORS.grid} vertical={false} />
            <XAxis dataKey="hour" tick={{ fontSize: 10 }} interval={1} />
            <YAxis yAxisId="rate" unit="%" tick={{ fontSize: 11 }} width={44} />
            <YAxis yAxisId="recall" orientation="right" domain={[0, 100]} unit="%" tick={{ fontSize: 11 }} width={44} />
            <Tooltip content={<ChartTooltip valueFormatter={(v) => `${v.toFixed(2)}%`} />} />
            <Legend wrapperStyle={{ fontSize: 11 }} />
            <Bar yAxisId="rate" dataKey="fraudRate" name="Fraud rate %" fill="#f3c9b6" />
            <Line yAxisId="recall" dataKey="recall" name="Recall %" stroke="#1ea64a" strokeWidth={2} dot={false} />
          </ComposedChart>
        </ResponsiveContainer>
      </div>
    </Card>
  );
}

function MlThreshold({ rows }) {
  const data = rows.map((r) => ({ t: r.threshold.toFixed(2), precision: r.precision * 100, recall: r.recall * 100, f1: r.f1 * 100 }));
  const best = rows.reduce((a, b) => (b.f1 > (a?.f1 ?? -1) ? b : a), null);
  return (
    <Card title="ML threshold what-if" icon={BarChart2} right={best && `best F1 at ${best.threshold.toFixed(2)}`} subtitle="Precision and recall among ML-scored transactions if everything scoring ≥ the threshold were flagged.">
      <div className="h-[240px]">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={COLORS.grid} vertical={false} />
            <XAxis dataKey="t" tick={{ fontSize: 10 }} interval={3} />
            <YAxis domain={[0, 100]} unit="%" tick={{ fontSize: 11 }} width={44} />
            <Tooltip content={<ChartTooltip labelFormatter={(t) => `threshold ${t}`} valueFormatter={(v) => `${v.toFixed(1)}%`} />} />
            <Legend wrapperStyle={{ fontSize: 11 }} />
            <Line dataKey="precision" name="Precision" stroke={COLORS.ink} strokeWidth={2} dot={false} />
            <Line dataKey="recall" name="Recall" stroke="#1ea64a" strokeWidth={2} dot={false} />
            <Line dataKey="f1" name="F1" stroke="#f5a524" strokeWidth={1.5} strokeDasharray="4 3" dot={false} />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </Card>
  );
}

function ScoreDist({ rows }) {
  const legit = rows.reduce((s, r) => s + r.legit, 0);
  const fraud = rows.reduce((s, r) => s + r.fraud, 0);
  const data = rows.map((r) => ({ s: r.score.toFixed(2), legit: (r.legit / legit) * 100, fraud: (r.fraud / fraud) * 100 }));
  return (
    <Card title="ML score distribution" icon={BarChart2} right="share of each class" subtitle="Where the model puts fraud and legit transactions.">
      <div className="h-[240px]">
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} barGap={0} barCategoryGap={0} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={COLORS.grid} vertical={false} />
            <XAxis dataKey="s" tick={{ fontSize: 10 }} interval={19} />
            <YAxis unit="%" tick={{ fontSize: 11 }} width={44} />
            <Tooltip content={<ChartTooltip labelFormatter={(s) => `score ${s}`} valueFormatter={(v) => `${v.toFixed(2)}%`} />} />
            <Legend wrapperStyle={{ fontSize: 11 }} />
            <Bar dataKey="legit" name={`Legit (${fmtNum(legit)})`} fill="#1ea64a" />
            <Bar dataKey="fraud" name={`Fraud (${fmtNum(fraud)})`} fill="#e5484d" />
          </BarChart>
        </ResponsiveContainer>
      </div>
    </Card>
  );
}

function Drift({ rows }) {
  const baseline = rows.find((r) => r.baseline_batch_date)?.baseline_batch_date;
  return (
    <Card title="Feature drift" icon={Activity} right={baseline ? `vs ${shortDay(baseline)}` : 'no baseline yet'} subtitle={`PSI of each ML feature against the previous batch day (> ${PSI_ALERT} = drift), and its missing rate.`}>
      <div className="max-h-[240px] overflow-auto">
        <table className="w-full text-caption font-mono normal-case">
          <thead className="sticky top-0 bg-figma-canvas">
            <tr className="text-left uppercase border-b border-figma-hairline"><th className="py-1 font-medium">Feature</th><th className="py-1 font-medium text-right">PSI</th><th className="py-1 font-medium text-right">Null</th></tr>
          </thead>
          <tbody>
            {rows.map((r) => {
              const bad = (r.psi ?? 0) > PSI_ALERT;
              const nullBad = r.null_rate > 0.2;
              return (
                <tr key={r.feature} className="border-b border-figma-hairlineSoft">
                  <td className="py-1">{r.feature}</td>
                  <td className={`py-1 text-right ${bad ? 'text-figma-accentMagenta font-bold' : ''}`}>{r.psi == null ? '–' : r.psi.toFixed(3)}</td>
                  <td className={`py-1 text-right ${nullBad ? 'text-figma-accentMagenta font-bold' : ''}`}>{pct(r.null_rate)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </Card>
  );
}

function Mules({ rows }) {
  return (
    <Card title="Mule candidates" icon={Users} subtitle="P2P receivers with fraud money from several victims; caught = share of what they received that was flagged.">
      <table className="w-full text-body-sm">
        <thead>
          <tr className="text-left text-caption uppercase border-b border-figma-hairline">
            <th className="py-1.5 font-medium">Account</th><th className="py-1.5 font-medium text-right">Victims</th>
            <th className="py-1.5 font-medium text-right">Fraud received</th><th className="py-1.5 font-medium text-right">Leaked</th>
            <th className="py-1.5 font-medium text-right">Caught</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={r.account_id} className="border-b border-figma-hairlineSoft">
              <td className="py-1.5 font-mono text-caption">{r.account_id}{r.is_pool_account ? '' : <span className="ml-1 opacity-50">(outside pool)</span>}</td>
              <td className="py-1.5 font-mono text-right">{fmtNum(r.n_victims)}</td>
              <td className="py-1.5 font-mono text-right">{fmtVnd(r.amount_fraud)}</td>
              <td className="py-1.5 font-mono text-right text-figma-accentMagenta">{fmtVnd(r.amount_fraud_leaked)}</td>
              <td className="py-1.5 font-mono text-right">{pct(r.n_flagged / r.n_received, 0)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </Card>
  );
}

function Segments({ rows }) {
  const enough = rows.filter((r) => r.n_accounts >= 20).map((r) => ({
    ...r, name: `${r.persona} · ${r.kyc_level === 'BASIC' ? 'KYC basic' : 'biometric'} · ${r.age_bucket}`,
    victimRate: r.n_victims / r.n_accounts, falseAlarmRate: r.n_false_alarm / r.n_tx,
  }));
  const targeted = [...enough].sort((a, b) => b.victimRate - a.victimRate).slice(0, 5);
  const falseAlarm = [...enough].sort((a, b) => b.falseAlarmRate - a.falseAlarmRate).slice(0, 5);
  const List = ({ title, items, value }) => (
    <div>
      <div className="text-caption uppercase font-medium mb-1">{title}</div>
      {items.map((r) => (
        <div key={r.name} className="flex justify-between border-b border-figma-hairlineSoft py-1 text-caption">
          <span className="normal-case">{r.name}</span><span className="font-mono">{value(r)}</span>
        </div>
      ))}
    </div>
  );
  return (
    <Card title="Customer segments" icon={Users} subtitle="By the sender's profile (persona, KYC, account age): who gets targeted, and who gets flagged by mistake.">
      <div className="space-y-4">
        <List title="Most targeted (victims / accounts)" items={targeted} value={(r) => `${pct(r.victimRate, 2)} · lost ${fmtVnd(r.amount_lost)}`} />
        <List title="Most false alarms (per transaction)" items={falseAlarm} value={(r) => pct(r.falseAlarmRate, 3)} />
      </div>
    </Card>
  );
}

function Ops({ rows }) {
  const hours = [...new Set(rows.map((r) => r.real_hour))].sort((a, b) => a - b);
  const data = hours.map((h) => Object.fromEntries([['hour', `${String(h).padStart(2, '0')}h`],
    ...rows.filter((r) => r.real_hour === h).map((r) => [r.decided_by, r.p99_ms])]));
  return (
    <Card title="Decision latency (p99) by real hour" icon={Clock} subtitle="Kafka append → decision, per deciding layer, Vietnam time. SLA 1,000 ms.">
      <div className="h-[240px]">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={COLORS.grid} vertical={false} />
            <XAxis dataKey="hour" tick={{ fontSize: 11 }} />
            <YAxis unit=" ms" tick={{ fontSize: 11 }} width={60} />
            <Tooltip content={<ChartTooltip valueFormatter={(v) => `${fmtNum(Math.round(v))} ms`} />} />
            <Legend wrapperStyle={{ fontSize: 11 }} />
            {Object.entries(LAYER_COLORS).map(([k, c]) => <Line key={k} dataKey={k} name={k} stroke={c} strokeWidth={2} dot={false} />)}
          </LineChart>
        </ResponsiveContainer>
      </div>
    </Card>
  );
}

function Dashboard({ day, days }) {
  const { data, error } = useApi('/batch/day', { date: day }, 0);
  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  const r = data.report;
  if (!r?.has_data) return <Empty>No transaction was processed on this batch day.</Empty>;
  return (
    <div className="space-y-4">
      <Kpis r={r} />
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        <div className="lg:col-span-2"><Trend days={days} /></div>
        <Quality rows={data.quality} />
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Patterns rows={data.patterns} />
        <Hours rows={data.hours} />
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        <MlThreshold rows={data.ml_threshold} />
        <ScoreDist rows={data.score_dist} />
        <Drift rows={data.drift} />
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        <div className="lg:col-span-2"><Mules rows={data.mules} /></div>
        <Segments rows={data.segments} />
      </div>
      <Ops rows={data.ops} />
    </div>
  );
}

// the batch's own HTML report, shown as written (inline CSS, no script: sandboxed iframe)
function Report({ day, uri }) {
  const { data, error } = useApi('/batch/report', { date: day }, 0);
  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  const open = () => {
    const url = URL.createObjectURL(new Blob([data.html], { type: 'text/html' }));
    window.open(url, '_blank', 'noopener');
  };
  return (
    <Card
      title="End-of-day report"
      icon={FileText}
      right={<button type="button" onClick={open} className="flex items-center gap-1 font-sans font-semibold"><ExternalLink className="w-3.5 h-3.5" />Open in a new tab</button>}
      subtitle={<>Written by the batch (write_report) to <span className="font-mono">{uri}</span>.</>}
    >
      <iframe title={`Report ${day}`} srcDoc={data.html} sandbox="allow-popups" className="w-full h-[1400px] rounded-md border border-figma-hairline bg-white" />
    </Card>
  );
}

export default function BatchView({ onUpdated }) {
  const { data, error } = useApi('/batch/days', {}, 0);
  const [day, setDay] = useState(null);
  const [view, setView] = useState('dashboard');
  useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);
  useEffect(() => { if (data?.days?.length && !day) setDay(data.days[0].batch_date); }, [data, day]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  if (!data.days.length) {
    return <Empty>No batch day yet: run the batch (infra/scripts/up.sh batch --date YYYY-MM-DD) to fill fraud_gold.</Empty>;
  }
  const current = data.days.find((d) => d.batch_date === day) || data.days[0];

  return (
    <div className="space-y-4">
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="space-y-1.5">
            <div className="text-caption uppercase font-medium">Batch day (real day, Vietnam time)</div>
            <DayPicker days={data.days} day={current.batch_date} setDay={setDay} />
          </div>
          <Segmented value={view} onChange={setView} options={[['dashboard', 'Dashboard', BarChart2], ['report', 'Report', FileText]]} />
        </div>
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <div className="text-body-sm font-bold">{current.headline}</div>
          <div className="text-caption font-mono normal-case opacity-70">batch run {current.generated_at?.slice(0, 16)} UTC</div>
        </div>
        {current.highlights && (
          <ul className="text-caption normal-case list-disc pl-5 space-y-0.5">
            {current.highlights.split('\n').map((h) => <li key={h}>{h}</li>)}
          </ul>
        )}
      </div>
      {view === 'dashboard'
        ? <Dashboard day={current.batch_date} days={data.days} />
        : <Report day={current.batch_date} uri={current.report_uri} />}
    </div>
  );
}
