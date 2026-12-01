import React from 'react';
import { Radar, Coins, Smartphone, MapPin, Clock } from 'lucide-react';
import {
  ResponsiveContainer, BarChart, Bar, ComposedChart, Line, ScatterChart, Scatter, XAxis, YAxis, ZAxis,
  CartesianGrid, Tooltip, Legend, ReferenceDot,
} from 'recharts';
import { Card, ChartTooltip, Empty, ErrorBanner, Loading } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtCompact, fmtNum, fmtVnd, pct } from '../../lib/format';
import { COLORS } from '../../lib/theme';

// city centres used by the transaction generator (transaction-generator/src/config/settings.py)
const CITIES = [
  { name: 'Hanoi', lat: 21.0285, lon: 105.8542 },
  { name: 'Hai Phong', lat: 20.8449, lon: 106.6881 },
  { name: 'Da Nang', lat: 16.0544, lon: 108.2022 },
  { name: 'HCM City', lat: 10.7626, lon: 106.6602 },
  { name: 'Can Tho', lat: 10.0452, lon: 105.7469 },
];

const PATTERN_LABEL = {
  HIGH_AMOUNT_SINGLE: 'High amount',
  JAILBROKEN_DEVICE: 'Jailbroken device',
  SHORT_SESSION: 'Short session',
  NEW_DEVICE: 'New device',
  BLACKLISTED_TARGET: 'Blacklisted target',
  IMPOSSIBLE_TRAVEL: 'Impossible travel',
  RAPID_FANOUT: 'Rapid fan-out',
  BRUTE_FORCE: 'Brute force',
};

const HOURS = Array.from({ length: 24 }, (_, h) => h);

function HourHeatmap({ cells, patternOrder }) {
  const byPattern = {};
  for (const c of cells) (byPattern[c.pattern] ||= {})[c.hour] = c;
  const rows = patternOrder.filter((p) => byPattern[p]);

  return (
    <div className="overflow-x-auto">
      <table className="w-full border-separate font-mono text-caption" style={{ borderSpacing: 3 }}>
        <thead>
          <tr>
            <th />
            {HOURS.map((h) => <th key={h} className="font-medium text-center w-8">{String(h).padStart(2, '0')}</th>)}
            <th className="text-right pl-2">Peak</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((pattern) => {
            const row = byPattern[pattern];
            const max = Math.max(...Object.values(row).map((c) => c.total));
            const peak = Object.values(row).reduce((a, b) => (b.total > a.total ? b : a));
            return (
              <tr key={pattern}>
                <td className="font-sans text-body-sm pr-2 whitespace-nowrap">{PATTERN_LABEL[pattern] || pattern}</td>
                {HOURS.map((h) => {
                  const c = row[h];
                  const share = c ? c.total / max : 0;
                  const missed = c ? c.total - c.caught : 0;
                  return (
                    <td
                      key={h}
                      title={c ? `${PATTERN_LABEL[pattern] || pattern} · ${String(h).padStart(2, '0')}:00–${String(h).padStart(2, '0')}:59 (sim)\n${c.total} fraud tx, ${c.caught} caught, ${missed} missed` : 'no fraud'}
                      className="relative h-8 rounded-xs text-center align-middle"
                      style={{ background: c ? `rgba(31, 29, 61, ${0.08 + 0.92 * share})` : COLORS.grid, color: share > 0.5 ? '#fff' : COLORS.ink }}
                    >
                      {c ? c.total : ''}
                      {missed > 0 && <span className="absolute top-0.5 right-0.5 w-1.5 h-1.5 rounded-full" style={{ background: COLORS.missed }} />}
                    </td>
                  );
                })}
                <td className="text-right pl-2 whitespace-nowrap">{String(peak.hour).padStart(2, '0')}:00</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <div className="flex items-center gap-4 mt-2 text-caption normal-case">
        <span className="flex items-center gap-1.5">
          <span className="w-16 h-2 rounded-pill" style={{ background: 'linear-gradient(to right, rgba(31,29,61,0.08), rgba(31,29,61,1))' }} />
          share of that pattern's fraud in the hour (row-normalised)
        </span>
        <span className="flex items-center gap-1.5">
          <span className="w-1.5 h-1.5 rounded-full" style={{ background: COLORS.missed }} /> some fraud missed
        </span>
      </div>
    </div>
  );
}

export default function IntelligenceView({ windowMinutes, refreshMs, onUpdated }) {
  const { data, error } = useApi('/intelligence', { minutes: windowMinutes }, refreshMs);
  React.useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;

  const patterns = data.patterns.map((p) => ({
    ...p,
    label: PATTERN_LABEL[p.pattern] || p.pattern,
    missed: p.total - p.caught,
  }));
  const amounts = data.amounts.map((a) => {
    const total = a.approved + a.alert + a.block;
    return { ...a, label: `≥ ${fmtCompact(a.bucket)}`, total, flaggedPct: Number(pct(a.alert + a.block, total, 2)) };
  });
  const channels = data.channels.map((c) => ({
    ...c,
    fraudPct: Number(pct(c.fraud, c.total, 2)),
    flaggedPct: Number(pct(c.flagged, c.total, 2)),
  }));
  const ruleHits = data.points.filter((p) => p.detector.startsWith('RULE'));
  const cepHits = data.points.filter((p) => p.detector.startsWith('CEP'));

  return (
    <div className="space-y-4">
      <ErrorBanner error={error} />

      <div className="grid grid-cols-1 lg:grid-cols-10 gap-4">
        <Card
          title="Fraud Patterns · Caught vs Missed"
          icon={Radar}
          subtitle="Ground-truth fraud by scenario, split by the detection layer that stopped it."
          className="lg:col-span-6"
        >
          {patterns.length === 0 ? <Empty>No fraud in the selected window.</Empty> : (
            <>
              <div className="h-[260px]">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={patterns} layout="vertical" margin={{ top: 4, right: 16, left: 8, bottom: 0 }}>
                    <CartesianGrid stroke={COLORS.grid} horizontal={false} />
                    <XAxis type="number" tick={{ fontSize: 11 }} allowDecimals={false} />
                    <YAxis type="category" dataKey="label" width={120} tick={{ fontSize: 11 }} />
                    <Tooltip content={<ChartTooltip valueFormatter={fmtNum} />} />
                    <Legend wrapperStyle={{ fontSize: 11 }} />
                    <Bar dataKey="by_cep" name="Caught by CEP" stackId="p" fill={COLORS.cep} />
                    <Bar dataKey="by_rule" name="Caught by rule" stackId="p" fill={COLORS.rule} />
                    <Bar dataKey="missed" name="Missed" stackId="p" fill={COLORS.missed} radius={[0, 3, 3, 0]} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
              <table className="w-full text-body-sm font-mono mt-2">
                <thead className="text-caption uppercase border-b border-figma-hairline">
                  <tr><th className="text-left py-1.5">Pattern</th><th className="text-right">Fraud tx</th><th className="text-right">Catch rate</th><th className="text-right">Money lost (missed)</th></tr>
                </thead>
                <tbody className="divide-y divide-figma-hairlineSoft">
                  {patterns.map((p) => (
                    <tr key={p.pattern}>
                      <td className="py-1.5 font-sans">{p.label}</td>
                      <td className="text-right">{fmtNum(p.total)}</td>
                      <td className={`text-right font-bold ${p.missed ? 'text-figma-accentMagenta' : 'text-figma-success'}`}>{/* never rounded up to 100.0% while some fraud got through */}
                        {p.missed ? Math.min(Number(pct(p.caught, p.total)), 99.9).toFixed(1) : pct(p.caught, p.total)}%
                        {p.missed > 0 && <span className="font-normal opacity-70"> ({fmtNum(p.missed)} missed)</span>}</td>
                      <td className="text-right">{p.missed_amount ? fmtVnd(p.missed_amount) : '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </>
          )}
        </Card>

        <Card
          title="Flagged Locations"
          icon={MapPin}
          right={`${fmtNum(data.points.length)} latest`}
          subtitle="GPS of the most recent alerted / blocked transactions."
          className="lg:col-span-4"
        >
          {data.points.length === 0 ? <Empty /> : (
            <div className="h-[420px] bg-figma-surfaceSoft rounded-md">
              <ResponsiveContainer width="100%" height="100%">
                <ScatterChart margin={{ top: 12, right: 12, left: -16, bottom: 4 }}>
                  <CartesianGrid stroke={COLORS.grid} />
                  <XAxis type="number" dataKey="lon" domain={[102, 110]} tick={{ fontSize: 10 }} tickFormatter={(v) => `${v}°E`} />
                  <YAxis type="number" dataKey="lat" domain={[8, 23.5]} tick={{ fontSize: 10 }} tickFormatter={(v) => `${v}°N`} />
                  <ZAxis range={[18, 18]} />
                  <Tooltip
                    cursor={false}
                    content={({ active, payload }) => active && payload?.length ? (
                      <div className="bg-figma-canvas border border-figma-hairline rounded-md shadow-elev-2 px-3 py-2 text-caption font-mono">
                        <div className="font-bold">{payload[0].payload.detector}</div>
                        <div>{payload[0].payload.decision} · {fmtVnd(payload[0].payload.amount)}</div>
                        <div className="opacity-60">{payload[0].payload.lat.toFixed(3)}, {payload[0].payload.lon.toFixed(3)}</div>
                      </div>
                    ) : null}
                  />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Scatter name="Rule hit" data={ruleHits} fill={COLORS.ruleStroke} fillOpacity={0.7} />
                  <Scatter name="CEP hit" data={cepHits} fill="#7b5cd6" fillOpacity={0.6} />
                  {CITIES.map((c) => (
                    <ReferenceDot key={c.name} x={c.lon} y={c.lat} r={3} fill={COLORS.ink} stroke="none"
                      label={{ value: c.name, position: 'right', fontSize: 10, fill: COLORS.ink }} />
                  ))}
                </ScatterChart>
              </ResponsiveContainer>
            </div>
          )}
        </Card>
      </div>

      <Card
        title="Fraud by Hour of Day"
        icon={Clock}
        right="simulated clock"
        subtitle="When each fraud scenario happens, by the transaction's simulated hour. Use it to time-box stricter rules."
      >
        {data.heatmap.length === 0 ? <Empty>No fraud in the selected window.</Empty> : (
          <HourHeatmap cells={data.heatmap} patternOrder={patterns.map((p) => p.pattern)} />
        )}
      </Card>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card title="Amount Profile" icon={Coins} subtitle="Transactions per amount band (bars) and the share that was flagged (line).">
          {amounts.length === 0 ? <Empty /> : (
            <div className="h-[280px]">
              <ResponsiveContainer width="100%" height="100%">
                <ComposedChart data={amounts} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
                  <CartesianGrid stroke={COLORS.grid} vertical={false} />
                  <XAxis dataKey="label" tick={{ fontSize: 11 }} />
                  <YAxis yAxisId="count" tick={{ fontSize: 11 }} tickFormatter={fmtNum} />
                  <YAxis yAxisId="pct" orientation="right" tick={{ fontSize: 11 }} unit="%" />
                  <Tooltip content={<ChartTooltip valueFormatter={(v, k) => (k === 'flaggedPct' ? `${v}%` : fmtNum(v))} />} />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Bar yAxisId="count" dataKey="total" name="Transactions" fill={COLORS.approved} radius={[3, 3, 0, 0]} />
                  <Line yAxisId="pct" type="monotone" dataKey="flaggedPct" name="% flagged" stroke={COLORS.block} strokeWidth={2} dot={{ r: 3 }} />
                </ComposedChart>
              </ResponsiveContainer>
            </div>
          )}
        </Card>

        <Card title="Channel Risk" icon={Smartphone} subtitle="Real fraud rate vs. flag rate per channel — a flag rate far above the fraud rate means wasted friction.">
          {channels.length === 0 ? <Empty /> : (
            <div className="h-[280px]">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={channels} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
                  <CartesianGrid stroke={COLORS.grid} vertical={false} />
                  <XAxis dataKey="channel" tick={{ fontSize: 10 }} />
                  <YAxis tick={{ fontSize: 11 }} unit="%" />
                  <Tooltip content={<ChartTooltip valueFormatter={(v) => `${v}%`} />} />
                  <Legend wrapperStyle={{ fontSize: 11 }} />
                  <Bar dataKey="fraudPct" name="Fraud rate" fill={COLORS.missed} radius={[3, 3, 0, 0]} />
                  <Bar dataKey="flaggedPct" name="Flag rate" fill={COLORS.block} radius={[3, 3, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          )}
        </Card>
      </div>
    </div>
  );
}
