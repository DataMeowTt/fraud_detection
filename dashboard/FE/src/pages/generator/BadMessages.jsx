import React, { useState } from 'react';
import { AlertTriangle } from 'lucide-react';
import { Card, ErrorBanner } from '../../components/ui';
import { postJson, useApi } from '../../api/client';

// DLQ demo: inject malformed messages into a run (transaction-generator/src/generator/bad_messages.py) and follow
// them through Flink's DLQ and dlq-tool (routes/generator.py: POST /bad, GET /bad).
const CASES = {
  OVERFLOW_AMOUNT: {
    flink: 'MAPPING_ERROR',
    desc: "amount = 18,446,744,073,709,551,615 (2^64 − 1): a valid JSON integer (the schema has no maximum) above Flink's long.",
    path: 'dlq-tool: schema OK → replayed unchanged ×3 → Flink fails every time → dropped "still failing after 3 replays".',
  },
  AMOUNT_AS_STRING: {
    flink: 'SCHEMA_VIOLATION',
    desc: 'amount sent as a decimal string ("<amount>.7") instead of an integer.',
    path: 'dlq-tool: round_amount fixes it → replayed once → Flink decides it → recovered.',
  },
  MISSING_FIELD: {
    flink: 'SCHEMA_VIOLATION',
    desc: 'required field channel removed.',
    path: 'dlq-tool: no fix can add it → still invalid → dropped at once (0 replays).',
  },
  TRUNCATED_JSON: {
    flink: 'INVALID_JSON',
    desc: 'payload cut off mid-object.',
    path: 'dlq-tool: rawPayload is not valid JSON → dropped at once (0 replays).',
  },
};
const ACTIVE = ['STARTING', 'RESETTING', 'WARMUP', 'RUNNING'];
const STEP = {
  plain: 'bg-figma-surfaceSoft border-figma-hairline',
  fail: 'bg-figma-blockPink border-figma-blockPink',
  replay: 'bg-figma-blockCream border-figma-blockCream',
  ok: 'bg-figma-blockMint border-figma-blockMint',
  drop: 'bg-figma-blockNavy border-figma-blockNavy text-figma-inverseInk',
};
const OUTCOME = {
  SENT: ['bg-figma-surfaceSoft', 'SENT'],
  IN_DLQ: ['bg-figma-surfaceSoft', 'IN DLQ…'],
  RECOVERED: ['bg-figma-blockMint text-figma-success', 'RECOVERED'],
  DROPPED: ['bg-figma-blockNavy text-figma-inverseInk', 'DROPPED'],
};

// sent → Flink fails (attempt 0) → replay 1 → Flink fails (attempt 1) … → dropped / Flink decided it
function steps(m) {
  const out = [['plain', 'sent']];
  m.failures.forEach((f) => {
    if (f.attempt > 0) out.push(['replay', `replay ${f.attempt}`]);
    out.push(['fail', `Flink ${f.error_type} · attempt ${f.attempt}`]);
  });
  if (m.recovered) {
    const last = m.failures.length ? m.failures[m.failures.length - 1].attempt : -1;
    if (last >= 0) out.push(['replay', `replay ${last + 1}`]);
    out.push(['ok', 'Flink decided it']);
  }
  if (m.dropped) out.push(['drop', `dropped: ${m.dropped}`]);
  return out;
}

function Stat({ label, value, sub, tone = '' }) {
  return (
    <div className={`border border-figma-hairline rounded-lg px-3 py-2 ${tone}`}>
      <div className="text-caption uppercase font-medium">{label}</div>
      <div className="font-mono font-bold text-lg mt-0.5">{value}</div>
      {sub && <div className="text-caption normal-case opacity-60">{sub}</div>}
    </div>
  );
}

export default function BadMessages({ run, cases }) {
  const [error, setError] = useState(null);
  const sent = run?.bad_sent || 0;
  const { data } = useApi(sent ? '/generator/bad' : null, { sent }, 10000);
  const messages = data?.messages || [];
  const canInject = !!run?.active && ACTIVE.includes(run.state);

  const inject = (c) => postJson('/generator/bad', { case: c }).then(() => setError(null)).catch((e) => setError(e.message));

  const failures = messages.reduce((n, m) => n + m.failures.length, 0);
  const dropped = messages.filter((m) => m.outcome === 'DROPPED').length;
  const replays = messages.reduce((n, m) => n + m.failures.filter((f) => f.attempt > 0).length + (m.recovered && m.failures.length ? 1 : 0), 0);

  let status;
  if (!canInject) status = <span className="px-2.5 py-0.5 rounded-pill bg-figma-surfaceSoft">no active run</span>;
  else if (run.state === 'RUNNING') status = <span className="px-2.5 py-0.5 rounded-pill bg-figma-blockMint text-figma-success">generator RUNNING · sent with the next tick (~1 s)</span>;
  else status = <span className="px-2.5 py-0.5 rounded-pill bg-figma-surfaceSoft">generator {run.state} · queued until the first recorded tick</span>;

  return (
    <Card
      title="Bad messages · DLQ demo"
      icon={AlertTriangle}
      right={status}
      subtitle={
        <>Inject one malformed message into <span className="font-mono">transactions</span> during a run: the generator sends it with its next
        tick. Flink dead-letters it to <span className="font-mono">transactions-dlq</span> and <span className="font-mono">fraud.dlq_records</span>;
        dlq-tool fixes what it can and replays it (max 3), and writes what it gives up on to <span className="font-mono">fraud.dlq_records</span>.
        The path below is read from those tables, so it trails by about a Flink checkpoint (~1 min).</>
      }
    >
      <ErrorBanner error={error} />
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-2">
        {Object.keys(cases).map((c) => (
          <div key={c} className="flex gap-3 items-start border border-figma-ink rounded-lg px-3 py-2.5">
            <div className="flex-1">
              <span className="font-mono text-body-sm font-bold">{c}</span>{' '}
              <span className="text-caption opacity-60">{CASES[c]?.flink}</span>
              <div className="text-body-sm mt-0.5">{CASES[c]?.desc || cases[c]}</div>
              <div className="text-caption normal-case opacity-70 mt-0.5">{CASES[c]?.path}</div>
            </div>
            <button
              type="button"
              disabled={!canInject}
              title={canInject ? 'Send with the next tick' : 'Start a run first'}
              onClick={() => inject(c)}
              className="px-3.5 py-1.5 rounded-pill bg-figma-primary text-figma-onPrimary text-body-sm font-semibold disabled:opacity-40"
            >
              Inject
            </button>
          </div>
        ))}
      </div>

      <div className="grid grid-cols-2 lg:grid-cols-5 gap-2 my-3">
        <Stat label="Bad sent" value={sent} sub={run?.bad_queued ? `${run.bad_queued} queued` : null} />
        <Stat label="Replays" value={replays} />
        <Stat label="Recovered" value={messages.filter((m) => m.outcome === 'RECOVERED').length} />
        <Stat label="Dropped" value={dropped} tone={dropped ? 'bg-figma-blockPink border-figma-blockPink' : ''} />
        <Stat label="dlq_records rows" value={failures + dropped} sub={`${failures} Flink · ${dropped} dlq-tool`} />
      </div>

      {messages.length === 0 ? (
        <div className="text-center py-5 text-body-sm opacity-60">
          {sent ? 'Sent: waiting for the tables (~1 min)…' : 'No bad message injected yet: start a run, then press Inject.'}
        </div>
      ) : (
        <table className="w-full text-body-sm">
          <thead>
            <tr className="text-left text-caption uppercase border-b border-figma-hairline">
              <th className="py-1.5 px-2 font-medium w-40">Case</th>
              <th className="py-1.5 px-2 font-medium w-72">tx_id</th>
              <th className="py-1.5 px-2 font-medium">Path</th>
              <th className="py-1.5 px-2 font-medium w-28">Outcome</th>
            </tr>
          </thead>
          <tbody>
            {messages.map((m) => {
              const [tone, label] = OUTCOME[m.outcome];
              return (
                <tr key={m.tx_id} className="border-b border-figma-hairlineSoft align-top">
                  <td className="py-2 px-2 font-mono text-caption font-semibold">{m.case}</td>
                  <td className="py-2 px-2 font-mono text-caption normal-case">{m.tx_id}</td>
                  <td className="py-2 px-2">
                    <span className="inline-flex flex-wrap items-center gap-1 font-mono text-caption normal-case">
                      {steps(m).map(([kind, text], i) => (
                        <React.Fragment key={i}>
                          {i > 0 && '→'}
                          <span className={`rounded border px-1.5 ${STEP[kind]}`}>{text}</span>
                        </React.Fragment>
                      ))}
                    </span>
                  </td>
                  <td className="py-2 px-2">
                    <span className={`px-2.5 py-0.5 rounded-pill text-caption font-bold font-mono ${tone}`}>{label}</span>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
    </Card>
  );
}
