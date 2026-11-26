import React from 'react';
import { TrendingUp } from 'lucide-react';
import { ResponsiveContainer, AreaChart, BarChart, Area, Bar, XAxis, YAxis, CartesianGrid, Tooltip, Legend } from 'recharts';
import KpiMetrics from './KpiMetrics';
import DecisionBreakdownCard from './DecisionBreakdownCard';
import { Card, ChartTooltip, Empty, ErrorBanner, Loading } from '../../components/ui';
import { useApi } from '../../api/client';
import { fmtAxisTime, fmtBucket, fmtNum, fmtSim } from '../../lib/format';
import { COLORS, DECISION_COLORS } from '../../lib/theme';

export default function OverviewView({ windowMinutes, refreshMs, onUpdated }) {
  const { data, error } = useApi('/overview', { minutes: windowMinutes }, refreshMs);
  React.useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  const bucket = data.bucket_seconds;

  return (
    <div className="space-y-4">
      <ErrorBanner error={error} />
      <KpiMetrics overview={data} />

      <div className="grid grid-cols-1 lg:grid-cols-10 gap-4">
        <div className="lg:col-span-7">
          <Card
            title="Decisions Over Time"
            icon={TrendingUp}
            right={`simulated time · ${fmtBucket(bucket)} buckets`}
            subtitle="All transactions by decision on one scale (top), and the flagged ones zoomed in (bottom), by transaction event time."
            className="h-full"
          >
            {data.trend.length === 0 ? <Empty /> : (
              <div className="space-y-1">
                <div className="text-caption uppercase font-medium">All transactions</div>
                <div className="h-[200px]">
                  <ResponsiveContainer width="100%" height="100%">
                    <AreaChart data={data.trend} syncId="decisions" margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
                      <CartesianGrid stroke={COLORS.grid} vertical={false} />
                      <XAxis dataKey="time" hide />
                      <YAxis tick={{ fontSize: 11 }} tickFormatter={fmtNum} width={52} />
                      <Tooltip content={<ChartTooltip labelFormatter={(t) => `${fmtSim(t)} (sim)`} valueFormatter={fmtNum} />} />
                      <Area type="monotone" dataKey="approved" name="Approved" stackId="d" stroke={DECISION_COLORS.approved} fill={DECISION_COLORS.approved} fillOpacity={0.25} />
                      <Area type="monotone" dataKey="alert" name="Alert" stackId="d" stroke={DECISION_COLORS.alert} fill={DECISION_COLORS.alert} fillOpacity={0.9} />
                      <Area type="monotone" dataKey="block" name="Block" stackId="d" stroke={DECISION_COLORS.block} fill={DECISION_COLORS.block} fillOpacity={0.9} />
                    </AreaChart>
                  </ResponsiveContainer>
                </div>

                <div className="text-caption uppercase font-medium pt-2">Flagged only · zoomed scale</div>
                <div className="h-[150px]">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data.trend} syncId="decisions" margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
                      <CartesianGrid stroke={COLORS.grid} vertical={false} />
                      <XAxis dataKey="time" tickFormatter={(t) => fmtAxisTime(t, bucket)} tick={{ fontSize: 11 }} minTickGap={24} />
                      <YAxis tick={{ fontSize: 11 }} allowDecimals={false} width={52} />
                      <Tooltip content={<ChartTooltip labelFormatter={(t) => `${fmtSim(t)} (sim)`} valueFormatter={fmtNum} />} />
                      <Legend wrapperStyle={{ fontSize: 11 }} payload={[
                        { value: 'Approved', type: 'square', color: DECISION_COLORS.approved },
                        { value: 'Alert', type: 'square', color: DECISION_COLORS.alert },
                        { value: 'Block', type: 'square', color: DECISION_COLORS.block },
                      ]} />
                      <Bar dataKey="block" name="Block" stackId="f" fill={DECISION_COLORS.block} />
                      <Bar dataKey="alert" name="Alert" stackId="f" fill={DECISION_COLORS.alert} radius={[3, 3, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>
            )}
          </Card>
        </div>
        <div className="lg:col-span-3">
          <DecisionBreakdownCard current={data.current} />
        </div>
      </div>
    </div>
  );
}
