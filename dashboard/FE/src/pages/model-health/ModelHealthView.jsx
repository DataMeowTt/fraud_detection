import React from 'react';
import { Activity, Award, BarChart2, CheckCircle, Cpu, ShieldCheck, TrendingUp } from 'lucide-react';
import {
  ResponsiveContainer, BarChart, Bar, LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, ReferenceLine,
} from 'recharts';
import { Card, ChartTooltip, Empty, ErrorBanner, Loading, StatCard } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtAxisTime, fmtBucket, fmtNum, fmtSim, pct } from '../../lib/format';
import { COLORS, DECISION_COLORS } from '../../lib/theme';

const ratio = (a, b) => (b ? a / b : null);
const asPct = (v, digits = 1) => (v === null || v === undefined ? '—' : `${(v * 100).toFixed(digits)}%`);
// the histogram's x axis is the bin start (0.00 .. 0.99): a threshold is drawn at its bin
const binOf = (score) => (score === null || score === undefined ? null : Math.floor(score * 100) / 100);

export default function ModelHealthView({ windowMinutes, refreshMs, onUpdated }) {
  const { data, error } = useApi('/model-health', { minutes: windowMinutes }, refreshMs);
  React.useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  if (data.empty) return <><ErrorBanner error={error} /><Empty /></>;

  const { tp, fp, tn, fn } = data.confusion;
  const total = tp + fp + tn + fn;
  const precision = ratio(tp, tp + fp);
  const recall = ratio(tp, tp + fn);
  const f1 = precision !== null && recall !== null && precision + recall > 0
    ? (2 * precision * recall) / (precision + recall) : null;
  const fpr = ratio(fp, fp + tn);

  const fraudTotal = tp + fn;
  const legitTotal = fp + tn;
  // share of each class per score bin, so the few fraud cases are visible next to the legit mass
  const histogram = data.histogram.map((h) => ({
    score: h.score.toFixed(2),
    fraud: fraudTotal ? (h.fraud / fraudTotal) * 100 : 0,
    legit: legitTotal ? (h.legit / legitTotal) * 100 : 0,
    fraudN: h.fraud,
    legitN: h.legit,
  }));
  const trend = data.trend.map((p) => ({
    ...p,
    precisionPct: p.precision === null ? null : p.precision * 100,
    recallPct: p.recall === null ? null : p.recall * 100,
  }));
  const model = data.model;
  const bucket = data.bucket_seconds;

  return (
    <div className="space-y-4">
      <ErrorBanner error={error} />

      <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 gap-3">
        <StatCard label="Precision" icon={Award} value={asPct(precision)} sub="TP / (TP + FP)" />
        <StatCard label="Recall" icon={ShieldCheck} value={asPct(recall)} sub="TP / (TP + FN)" />
        <StatCard label="F1-Score" icon={Activity} value={asPct(f1)} sub="harmonic mean" />
        <StatCard
          label="ROC-AUC"
          icon={BarChart2}
          value={data.roc_auc === null ? '—' : data.roc_auc.toFixed(3)}
          sub={`PR-AUC ${data.pr_auc === null ? '—' : data.pr_auc.toFixed(3)}`}
        />
        <StatCard label="False Positive Rate" icon={CheckCircle} value={asPct(fpr, 3)} sub="FP / (FP + TN)" />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        <Card
          title="Confusion Matrix"
          icon={Cpu}
          right={`${fmtNum(total)} scored`}
          subtitle="ML-scored transactions (not already decided by a rule or CEP pattern): flagged = ALERT or BLOCK, against the generator's is_fraud label."
        >
          <div className="grid grid-cols-2 gap-2.5 font-mono">
            <Quadrant label="True Positive" n={tp} total={total} note="fraud caught" className="bg-figma-blockMint text-figma-success" />
            <Quadrant label="True Negative" n={tn} total={total} note="legit approved" className="bg-figma-blockLilac text-figma-ink" />
            <Quadrant label="False Positive" n={fp} total={total} note="false alarm" className="bg-figma-blockCream text-figma-ink" />
            <Quadrant label="False Negative" n={fn} total={total} note="fraud missed" className="bg-figma-blockNavy text-figma-inverseInk" />
          </div>
          <div className="mt-3 pt-2 border-t border-figma-hairlineSoft text-caption font-mono space-y-0.5">
            <div className="flex justify-between"><span>Model</span><span>{model.key}</span></div>
            {model.error ? (
              <div className="text-figma-accentMagenta normal-case">model details unavailable: {model.error}</div>
            ) : (
              <>
                <div className="flex justify-between">
                  <span>Thresholds</span>
                  <span>ALERT ≥ {model.alert_threshold ?? '—'} · BLOCK ≥ {model.block_threshold ?? '—'}</span>
                </div>
                <div className="flex justify-between"><span>Uploaded</span><span>{model.uploaded_at?.slice(0, 16)} UTC</span></div>
              </>
            )}
          </div>
        </Card>

        <Card
          title="Score Distribution"
          icon={BarChart2}
          right="share of each class"
          subtitle="Where the model puts fraud vs legit transactions; dashed lines are the ALERT and BLOCK thresholds."
          className="lg:col-span-2"
        >
          <div className="h-[260px]">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={histogram} barGap={0} barCategoryGap={0} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
                <CartesianGrid stroke={COLORS.grid} vertical={false} />
                <XAxis dataKey="score" tick={{ fontSize: 11 }} interval={9} />
                <YAxis tick={{ fontSize: 11 }} unit="%" width={44} />
                <Tooltip content={<ChartTooltip
                  labelFormatter={(s) => `score ${s} – ${(Number(s) + 0.01).toFixed(2)}`}
                  valueFormatter={(v) => `${v.toFixed(2)}%`}
                />} />
                <Legend wrapperStyle={{ fontSize: 11 }} />
                <Bar dataKey="legit" name={`Legit (${fmtNum(legitTotal)})`} fill={DECISION_COLORS.approved} />
                <Bar dataKey="fraud" name={`Fraud (${fmtNum(fraudTotal)})`} fill={DECISION_COLORS.block} />
                {binOf(model.alert_threshold) !== null && (
                  <ReferenceLine x={binOf(model.alert_threshold).toFixed(2)} stroke={DECISION_COLORS.alert} strokeDasharray="4 3" label={{ value: 'ALERT', fontSize: 10, position: 'top' }} />
                )}
                {binOf(model.block_threshold) !== null && (
                  <ReferenceLine x={binOf(model.block_threshold).toFixed(2)} stroke={DECISION_COLORS.block} strokeDasharray="4 3" label={{ value: 'BLOCK', fontSize: 10, position: 'top' }} />
                )}
              </BarChart>
            </ResponsiveContainer>
          </div>
        </Card>
      </div>

      <Card
        title="Model Quality & Latency Over Time"
        icon={TrendingUp}
        right={`simulated time · ${fmtBucket(bucket)} buckets`}
        subtitle="Precision and recall per bucket (a drop means drift), and the p99 decision latency (Kafka append → decision) of the ML-scored transactions."
      >
        <div className="h-[240px]">
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={trend} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
              <CartesianGrid stroke={COLORS.grid} vertical={false} />
              <XAxis dataKey="time" tickFormatter={(t) => fmtAxisTime(t, bucket)} tick={{ fontSize: 11 }} minTickGap={24} />
              <YAxis yAxisId="pct" domain={[0, 100]} tick={{ fontSize: 11 }} unit="%" width={44} />
              <YAxis yAxisId="ms" orientation="right" tick={{ fontSize: 11 }} unit=" ms" width={60} />
              <Tooltip content={<ChartTooltip
                labelFormatter={(t) => `${fmtSim(t)} (sim)`}
                valueFormatter={(v) => (v === null || v === undefined ? '—' : fmtNum(Math.round(v)))}
              />} />
              <Legend wrapperStyle={{ fontSize: 11 }} />
              <Line yAxisId="pct" type="monotone" dataKey="precisionPct" name="Precision %" stroke={COLORS.ink} strokeWidth={2} dot={false} connectNulls />
              <Line yAxisId="pct" type="monotone" dataKey="recallPct" name="Recall %" stroke={DECISION_COLORS.approved} strokeWidth={2} dot={false} connectNulls />
              <Line yAxisId="ms" type="monotone" dataKey="p99_ms" name="p99 latency (ms)" stroke={DECISION_COLORS.alert} strokeWidth={1.5} strokeDasharray="4 3" dot={false} connectNulls />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </Card>
    </div>
  );
}

function Quadrant({ label, n, total, note, className }) {
  return (
    <div className={`rounded-lg p-3 text-center ${className}`}>
      <div className="text-caption uppercase font-bold">{label}</div>
      <div className="text-card-title mt-0.5">{fmtNum(n)}</div>
      <div className="text-caption mt-0.5 opacity-80">{pct(n, total)}% · {note}</div>
    </div>
  );
}
