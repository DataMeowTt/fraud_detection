import React, { useEffect, useRef, useState } from 'react';
import { Play, Square, SlidersHorizontal, Activity, Terminal } from 'lucide-react';
import { Card, StatCard, ErrorBanner, Loading } from '../../components/ui';
import { useApi, postJson } from '../../api/client';
import { fmtNum, fmtSim, fmtTime } from '../../lib/format';
import BadMessages from './BadMessages';
import RuleEditor from './RuleEditor';

const ACTIVE_LABEL = {
  STARTING: 'Loading account pool',
  RESETTING: 'Resetting Flink + Kafka',
  WARMUP: 'Warming up (not recorded)',
  RUNNING: 'Sending',
  STOPPING: 'Stopping (flushing Kafka)',
};
const STATE_TONE = {
  RUNNING: 'bg-figma-blockMint text-figma-success',
  FINISHED: 'bg-figma-blockLilac',
  STOPPED: 'bg-figma-blockCream',
  FAILED: 'bg-figma-blockPink',
};

const inputClass = 'w-full bg-figma-canvas border border-figma-hairline rounded-md px-2.5 py-1.5 text-body-sm font-mono '
  + 'focus:outline-none focus:border-figma-ink disabled:opacity-50';

function Field({ label, hint, children }) {
  return (
    <label className="block space-y-1">
      <span className="text-caption uppercase font-medium">{label}</span>
      {children}
      {hint && <span className="block text-caption normal-case opacity-70">{hint}</span>}
    </label>
  );
}

// fraud tx per normal tx averaged over a simulated day, weighted by that hour's normal volume
function avgFraudRatio(defaults, form) {
  const { hour_load: load, fraud_ratio_by_hour: ratio } = defaults;
  const scale = Number(form.fraud_scale) || 0;
  const volume = load.map((l) => (form.mode === 'fixed'
    ? Number(form.fixed_tps) || 0
    : Number(form.min_tps) + (Number(form.max_tps) - Number(form.min_tps)) * l));
  const total = volume.reduce((a, b) => a + b, 0);
  if (!total) return { avg: 0, peak: 0, perDay: 0 };
  const fraud = volume.reduce((sum, v, h) => sum + v * ratio[h] * scale, 0);
  const ticksPerHour = defaults.ticks_per_day / 24;
  return { avg: fraud / total, peak: Math.max(...ratio) * scale, perDay: fraud * ticksPerHour, normalPerDay: total * ticksPerHour };
}

function RunForm({ status, disabled }) {
  const { defaults, default_start: defaultStart, earliest_start: earliest } = status;
  const [form, setForm] = useState({
    start_date: '',
    mode: 'curve',
    min_tps: String(defaults.min_tps),
    max_tps: String(defaults.max_tps),
    fixed_tps: '1000',
    fraud_scale: '1',
    days: '',
    warmup: String(defaults.warmup),
    seed: String(defaults.seed),
  });
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);
  const set = (key) => (e) => setForm((f) => ({ ...f, [key]: e.target.value }));
  const fraud = avgFraudRatio(defaults, form);
  const ticks = form.days ? Math.max(1, Math.round(Number(form.days) * defaults.ticks_per_day)) : null;

  const submit = async (e) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      await postJson('/generator/start', {
        start_date: form.start_date || null,
        min_tps: Number(form.min_tps),
        max_tps: Number(form.max_tps),
        fixed_tps: form.mode === 'fixed' ? Number(form.fixed_tps) : null,
        fraud_scale: Number(form.fraud_scale),
        days: form.days ? Number(form.days) : null,
        warmup: Number(form.warmup),
        seed: Number(form.seed),
      });
    } catch (err) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Card title="Run settings" icon={SlidersHorizontal} subtitle="Every run resets Flink and the Kafka topics, then publishes the rules before the first transaction.">
      <form onSubmit={submit} className="space-y-4">
        <fieldset disabled={disabled || busy} className="space-y-4">
          <Field
            label="Start date (simulated, local midnight)"
            hint={`Empty = ${defaultStart}.${earliest ? ` Must be on or after ${earliest} (end of the previous run).` : ''}`}
          >
            <input type="date" value={form.start_date} min={earliest || undefined} onChange={set('start_date')} className={inputClass} />
          </Field>

          <Field label="Throughput (normal tx per tick = per real second)">
            <div className="flex items-center space-x-1 bg-figma-surfaceSoft p-1 rounded-pill border border-figma-hairline w-fit">
              {[['curve', 'Hourly curve'], ['fixed', 'Fixed']].map(([id, label]) => (
                <button
                  key={id}
                  type="button"
                  onClick={() => setForm((f) => ({ ...f, mode: id }))}
                  className={`px-3 py-1 rounded-pill text-caption transition-colors ${
                    form.mode === id ? 'bg-figma-primary text-figma-onPrimary font-bold' : 'hover:bg-figma-canvas'
                  }`}
                >
                  {label}
                </button>
              ))}
            </div>
          </Field>
          {form.mode === 'curve' ? (
            <div className="grid grid-cols-2 gap-3">
              <Field label="Min TPS" hint="night low (2–4h)">
                <input type="number" min="1" value={form.min_tps} onChange={set('min_tps')} className={inputClass} required />
              </Field>
              <Field label="Max TPS" hint="lunch peak (11–13h)">
                <input type="number" min="1" value={form.max_tps} onChange={set('max_tps')} className={inputClass} required />
              </Field>
            </div>
          ) : (
            <Field label="Fixed TPS">
              <input type="number" min="1" value={form.fixed_tps} onChange={set('fixed_tps')} className={inputClass} required />
            </Field>
          )}

          <Field
            label="Fraud rate (× hourly curve)"
            hint={`≈ ${(fraud.avg * 100).toFixed(2)}% fraud per normal tx over a day (night peak ${(fraud.peak * 100).toFixed(1)}%) · ~${fmtNum(Math.round(fraud.perDay))} fraud / ${fmtNum(Math.round(fraud.normalPerDay))} normal tx per simulated day`}
          >
            <input type="number" min="0" max="20" step="0.1" value={form.fraud_scale} onChange={set('fraud_scale')} className={inputClass} required />
          </Field>

          <div className="grid grid-cols-3 gap-3">
            <Field label="Simulated days" hint={ticks ? `${ticks} ticks ≈ ${ticks}s` : 'empty = until Stop'}>
              <input type="number" min="0.01" step="any" value={form.days} onChange={set('days')} className={inputClass} placeholder="∞" />
            </Field>
            <Field label="Warmup ticks" hint="not recorded">
              <input type="number" min="0" value={form.warmup} onChange={set('warmup')} className={inputClass} required />
            </Field>
            <Field label="Seed">
              <input type="number" value={form.seed} onChange={set('seed')} className={inputClass} required />
            </Field>
          </div>

          <button
            type="submit"
            className="flex items-center space-x-1.5 px-4 py-2 rounded-pill bg-figma-primary text-figma-onPrimary text-body-sm font-bold disabled:opacity-40"
          >
            <Play className="w-3.5 h-3.5" />
            <span>{busy ? 'Starting…' : 'Start run'}</span>
          </button>
        </fieldset>
        {disabled && <p className="text-caption normal-case opacity-70">A run is active: stop it to start another.</p>}
        {error && <p className="text-caption normal-case font-mono text-figma-accentMagenta">{error}</p>}
      </form>
    </Card>
  );
}

function LiveControls({ run }) {
  const [tps, setTps] = useState('');
  const [error, setError] = useState(null);
  const call = (path, body) => postJson(path, body).then(() => setError(null)).catch((err) => setError(err.message));
  const stopping = run.state === 'STOPPING';

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-2">
        <input
          type="number"
          min="1"
          value={tps}
          onChange={(e) => setTps(e.target.value)}
          placeholder={run.fixed_tps ? String(run.fixed_tps) : 'TPS'}
          disabled={stopping}
          className={`${inputClass} w-28`}
        />
        <button
          onClick={() => tps && call('/generator/tps', { tps: Number(tps) })}
          disabled={stopping || !tps}
          className="px-3 py-1.5 rounded-pill border border-figma-hairline text-caption font-bold hover:bg-figma-surfaceSoft disabled:opacity-40"
        >
          Set TPS
        </button>
        <button
          onClick={() => call('/generator/tps', { tps: null })}
          disabled={stopping || !run.fixed_tps}
          className="px-3 py-1.5 rounded-pill border border-figma-hairline text-caption font-bold hover:bg-figma-surfaceSoft disabled:opacity-40"
        >
          Back to curve
        </button>
        <div className="flex-1" />
        <button
          onClick={() => call('/generator/stop')}
          disabled={stopping}
          className="flex items-center space-x-1.5 px-4 py-1.5 rounded-pill bg-figma-accentMagenta text-figma-inverseInk text-caption font-bold disabled:opacity-40"
        >
          <Square className="w-3 h-3" />
          <span>Stop</span>
        </button>
      </div>
      <p className="text-caption normal-case opacity-70">
        Throughput: {run.fixed_tps ? `fixed ${fmtNum(run.fixed_tps)}` : `hourly curve ${fmtNum(run.params.min_tps)}–${fmtNum(run.params.max_tps)}`} · a change applies after the ~5 ticks already buffered.
      </p>
      {error && <p className="text-caption normal-case font-mono text-figma-accentMagenta">{error}</p>}
    </div>
  );
}

function RunStatus({ run }) {
  if (!run) {
    return (
      <Card title="Run status" icon={Activity}>
        <p className="text-body-sm opacity-60 py-6 text-center">No run since the dashboard API started.</p>
      </Card>
    );
  }
  const label = run.active ? ACTIVE_LABEL[run.state] : run.state;
  return (
    <Card
      title="Run status"
      icon={Activity}
      right={<span className={`px-2.5 py-0.5 rounded-pill font-bold ${STATE_TONE[run.state] || 'bg-figma-surfaceSoft'}`}>{label}</span>}
    >
      <div className="space-y-4">
        <div className="grid grid-cols-2 xl:grid-cols-4 gap-3">
          <StatCard label="Ticks sent" value={fmtNum(run.ticks)} sub={`${(run.ticks / 60).toFixed(2)} simulated days`} />
          <StatCard label="Transactions" value={fmtNum(run.total)} sub={`last tick ${fmtNum(run.last_normal + run.last_fraud)}`} />
          <StatCard label="Fraud" value={fmtNum(run.total_fraud)} sub={`last tick ${fmtNum(run.last_fraud)}`} tone="pink" />
          <StatCard label="Simulated time" value={run.sim_time ? fmtSim(run.sim_time) : '—'} sub={`from ${fmtSim(run.sim_start)} (UTC)`} tone="cream" />
        </div>
        <div className="text-caption font-mono normal-case">
          started {fmtTime(run.started_at)}{run.ended_at && ` · ended ${fmtTime(run.ended_at)} · exit ${run.exit_code}`}
          {' · '}fraud × {run.params.fraud_scale} · seed {run.params.seed}
          {run.params.days ? ` · ${run.params.days} days` : ' · until stopped'}
        </div>
        {run.active && <LiveControls run={run} />}
      </div>
    </Card>
  );
}

function RunLog({ lines }) {
  const ref = useRef(null);
  useEffect(() => {
    if (ref.current) ref.current.scrollTop = ref.current.scrollHeight;
  }, [lines]);
  return (
    <Card title="Generator log" icon={Terminal} right={`last ${lines.length} lines`}>
      <pre ref={ref} className="h-80 overflow-auto bg-figma-surfaceSoft rounded-md p-3 text-caption font-mono normal-case whitespace-pre-wrap">
        {lines.length ? lines.join('\n') : 'No output yet.'}
      </pre>
    </Card>
  );
}

export default function GeneratorView() {
  const { data, error, loading } = useApi('/generator/status', {}, 2000);
  if (!data) return error ? <ErrorBanner error={error} /> : loading && <Loading />;
  const run = data.run;
  return (
    <>
      <ErrorBanner error={error} />
      <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
        <div className="lg:col-span-2">
          <RunForm status={data} disabled={!!run?.active} />
        </div>
        <div className="lg:col-span-3 space-y-4">
          <RunStatus run={run} />
          <RunLog lines={run?.log || []} />
        </div>
      </div>
      <div className="mt-4">
        <BadMessages run={run} cases={data.defaults.bad_cases || {}} />
      </div>
      <div className="mt-4">
        <RuleEditor />
      </div>
    </>
  );
}
