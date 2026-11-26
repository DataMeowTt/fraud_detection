import React from 'react';
import { ListChecks, ThumbsDown, Target, Ban } from 'lucide-react';
import { ResponsiveContainer, LineChart, Line } from 'recharts';
import { Card, Empty, ErrorBanner, Loading, StatCard } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtNum, fmtSim, fmtVnd, pct } from '../../lib/format';
import { COLORS } from '../../lib/theme';

function PrecisionBar({ value }) {
  const v = value ?? 0;
  const color = v >= 95 ? 'bg-figma-success' : v >= 80 ? 'bg-figma-ink' : 'bg-figma-accentMagenta';
  return (
    <div className="flex items-center space-x-2">
      <div className="w-20 h-1.5 rounded-pill bg-figma-hairline overflow-hidden">
        <div className={`h-full ${color}`} style={{ width: `${v}%` }} />
      </div>
      <span className="font-bold w-12 text-right">{value === null ? '—' : `${v}%`}</span>
    </div>
  );
}

function Sparkline({ data, color }) {
  if (!data?.length) return <span className="opacity-40">—</span>;
  return (
    <div className="w-28 h-7">
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={data}>
          <Line type="monotone" dataKey="hits" stroke={color} strokeWidth={1.5} dot={false} isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}

export default function RulesView({ windowMinutes, refreshMs, onUpdated }) {
  const { data, error } = useApi('/rules', { minutes: windowMinutes }, refreshMs);
  React.useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  const detectors = data.detectors;
  const hits = detectors.reduce((s, d) => s + d.hits, 0);
  const truePos = detectors.reduce((s, d) => s + d.true_fraud, 0);
  const falsePos = detectors.reduce((s, d) => s + d.false_positives, 0);
  const fpAmount = detectors.reduce((s, d) => s + d.false_positive_amount, 0);
  const noisiest = [...detectors].sort((a, b) => b.false_positives - a.false_positives)[0];

  return (
    <div className="space-y-4">
      <ErrorBanner error={error} />

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <StatCard label="Detector Hits" icon={ListChecks} value={fmtNum(hits)} sub={`${detectors.length} active detectors`} />
        <StatCard label="Overall Precision" icon={Target} value={`${pct(truePos, hits)}%`} sub={`${fmtNum(truePos)} hits were real fraud`} />
        <StatCard tone="coral" label="False Positives" icon={ThumbsDown} value={fmtNum(falsePos)}
          sub={noisiest?.false_positives ? `noisiest: ${noisiest.detector}` : 'none'} />
        <StatCard tone="pink" label="Legit Money Stopped" icon={Ban} value={fmtVnd(fpAmount)} sub="customer friction cost" />
      </div>

      <Card
        title="Rule & Pattern Effectiveness"
        icon={ListChecks}
        subtitle="Precision = share of a detector's hits that were real fraud. Low precision means customers are being stopped for nothing — candidates for tuning."
      >
        {detectors.length === 0 ? <Empty /> : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-body-sm">
              <thead className="bg-figma-surfaceSoft uppercase tracking-wider border-b border-figma-hairline text-caption font-mono">
                <tr>
                  <th className="py-2.5 px-3">Detector</th>
                  <th className="py-2.5 px-3 text-right">Hits</th>
                  <th className="py-2.5 px-3 text-right">Block / Alert</th>
                  <th className="py-2.5 px-3 text-right">Real fraud</th>
                  <th className="py-2.5 px-3 text-right">False pos.</th>
                  <th className="py-2.5 px-3">Precision</th>
                  <th className="py-2.5 px-3 text-right">Amount stopped</th>
                  <th className="py-2.5 px-3 text-right">Legit amount stopped</th>
                  <th className="py-2.5 px-3">Trend (sim)</th>
                  <th className="py-2.5 px-3 text-right">Last hit (sim)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-figma-hairlineSoft font-mono">
                {detectors.map((d) => {
                  const [layer, name] = d.detector.split(' · ');
                  return (
                    <tr key={d.detector} className="hover:bg-figma-surfaceSoft">
                      <td className="py-2.5 px-3 whitespace-nowrap">
                        <span className={`px-2 py-0.5 rounded-pill text-caption font-bold mr-2 ${layer === 'CEP' ? 'bg-figma-blockLilac' : 'bg-figma-blockCoral'}`}>{layer}</span>
                        <span className="font-bold">{name}</span>
                      </td>
                      <td className="py-2.5 px-3 text-right font-bold">{fmtNum(d.hits)}</td>
                      <td className="py-2.5 px-3 text-right">{fmtNum(d.blocks)} / {fmtNum(d.alerts)}</td>
                      <td className="py-2.5 px-3 text-right">{fmtNum(d.true_fraud)}</td>
                      <td className={`py-2.5 px-3 text-right ${d.false_positives ? 'text-figma-accentMagenta font-bold' : ''}`}>{fmtNum(d.false_positives)}</td>
                      <td className="py-2.5 px-3"><PrecisionBar value={d.precision} /></td>
                      <td className="py-2.5 px-3 text-right">{fmtVnd(d.amount)}</td>
                      <td className="py-2.5 px-3 text-right">{d.false_positive_amount ? fmtVnd(d.false_positive_amount) : '—'}</td>
                      <td className="py-2.5 px-3"><Sparkline data={d.trend} color={layer === 'CEP' ? '#7b5cd6' : COLORS.ruleStroke} /></td>
                      <td className="py-2.5 px-3 text-right whitespace-nowrap">{fmtSim(d.last_hit)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </Card>
    </div>
  );
}
