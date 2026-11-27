import React, { useEffect, useState } from 'react';
import { AlertTriangle, Plus, ShieldCheck } from 'lucide-react';
import { Card, ErrorBanner, Loading } from '../../components/ui';
import { fetchJson, sendJson } from '../../api/client';
import { fmtNum } from '../../lib/format';

// Rule layer of the Flink job: one condition on one transaction column per rule (routes/rule_editor.py).
// The column catalogue (types, allowed operators, options) comes from the API.
const SYMBOL = { GT: '>', GTE: '≥', LT: '<', LTE: '≤', EQ: '=', NEQ: '≠' };
const OP_LABEL = {
  number: SYMBOL,
  text: { EQ: '= equals', NEQ: '≠ not equals' },
  boolean: { EQ: '= is' },
};
const TYPE_TONE = { number: 'bg-figma-blockMint', text: 'bg-figma-blockLilac', boolean: 'bg-figma-blockCoral' };
const ACTION_BADGE = { ALERT: 'bg-figma-blockCream text-figma-ink', BLOCK: 'bg-figma-blockNavy text-figma-inverseInk' };
const shortField = (key) => key.split('.').pop();
const inputClass = 'w-full font-mono text-body-sm border border-figma-hairline rounded-md px-2.5 py-2 bg-figma-canvas focus:outline-none focus:ring-2 focus:ring-figma-ink disabled:bg-figma-surfaceSoft';

// number and boolean columns take one rule each (a disabled one counts); text columns take any number
function existingRule(rules, fields, key, exceptId) {
  const f = fields[key];
  if (!f || f.type === 'text') return null;
  return rules.find((r) => r.field === key && r.rule_id !== exceptId) || null;
}

function suggestId(d, f) {
  const base = shortField(d.field).replace(/_id$/, '').toUpperCase();
  const tail = f.type === 'number' ? `${d.operator}_${d.threshold || ''}` : String(d.value || '').toUpperCase();
  return `${base}_${tail}`.replace(/[^A-Z0-9_]+/g, '_').replace(/_+$/, '').slice(0, 48);
}

// the rules-updates message for a draft: threshold for a number column, value otherwise
function message(d, f) {
  const m = { rule_id: d.rule_id, field: d.field, operator: d.operator };
  if (f.type === 'number') m.threshold = d.threshold === '' ? null : Number(d.threshold);
  else m.value = String(d.value ?? '').trim();
  return { ...m, action: d.action, enabled: d.enabled };
}

function Condition({ rule, field }) {
  let value;
  if (field?.type === 'number') value = `${fmtNum(rule.threshold)}${field.unit ? ` ${field.unit}` : ''}`;
  else if (field?.labels?.[rule.value]) value = `${rule.value} · ${field.labels[rule.value]}`;
  else value = field?.type === 'text' ? `"${rule.value}"` : rule.value;
  return (
    <span className="inline-flex flex-wrap items-center gap-1.5">
      <span className="font-mono text-caption normal-case bg-figma-surfaceSoft border border-figma-hairline rounded px-1.5 py-0.5" title={rule.field}>
        {shortField(rule.field)}
      </span>
      <span className="font-mono font-bold">{SYMBOL[rule.operator] || rule.operator}</span>
      <span className="font-mono text-caption normal-case bg-figma-surfaceSoft border border-figma-hairline rounded px-1.5 py-0.5">{value}</span>
    </span>
  );
}

function ActionBadge({ action }) {
  return <span className={`px-2.5 py-0.5 rounded-pill text-caption font-bold font-mono ${ACTION_BADGE[action]}`}>{action}</span>;
}

function Switch({ on, onClick, title }) {
  return (
    <button
      type="button"
      onClick={onClick}
      title={title}
      className={`relative w-9 h-5 rounded-pill transition-colors ${on ? 'bg-figma-success' : 'bg-figma-hairline'}`}
    >
      <span className={`absolute top-[3px] w-3.5 h-3.5 rounded-full bg-white shadow transition-all ${on ? 'left-[19px]' : 'left-[3px]'}`} />
    </button>
  );
}

function Segmented({ options, value, onChange, tone = {} }) {
  return (
    <div className="inline-flex border border-figma-hairline rounded-pill p-0.5 gap-0.5">
      {options.map((o) => (
        <button
          key={o}
          type="button"
          onClick={() => onChange(o)}
          className={`px-3 py-1.5 rounded-pill text-body-sm font-semibold ${value === o ? tone[o] || 'bg-figma-primary text-figma-onPrimary' : ''}`}
        >
          {o}
        </button>
      ))}
    </div>
  );
}

function Label({ children }) {
  return <label className="block text-caption uppercase font-medium mb-1.5">{children}</label>;
}

function RuleForm({ editing, fields, rules, onChange, onCancel, onSubmit, onEditExisting, busy }) {
  const d = editing.draft;
  const f = fields[d.field];
  const self = editing.mode === 'edit' ? d.rule_id : null;
  const taken = existingRule(rules, fields, d.field, self);
  const groups = [...new Set(Object.values(fields).map((x) => x.group))];

  let valueInput;
  if (f.type === 'number') {
    const n = Number(d.threshold);
    valueInput = (
      <>
        <input className={inputClass} type="number" step="any" value={d.threshold} placeholder="0" onChange={(e) => onChange('threshold', e.target.value)} />
        <div className="text-caption normal-case opacity-70 mt-1">
          {d.threshold !== '' && Number.isFinite(n) ? `${fmtNum(n)}${f.unit ? ` ${f.unit}` : ''}` : f.unit ? `in ${f.unit}` : 'a number'}
        </div>
      </>
    );
  } else if (f.type === 'boolean') {
    valueInput = <Segmented options={['true', 'false']} value={d.value} onChange={(v) => onChange('value', v)} />;
  } else if (f.options) {
    valueInput = (
      <select className={inputClass} value={d.value} onChange={(e) => onChange('value', e.target.value)}>
        {f.options.map((o) => <option key={o} value={o}>{o}{f.labels ? ` · ${f.labels[o]}` : ''}</option>)}
      </select>
    );
  } else {
    valueInput = <input className={inputClass} type="text" value={d.value} placeholder={f.placeholder || ''} autoComplete="off" onChange={(e) => onChange('value', e.target.value)} />;
  }

  return (
    <form
      className="border border-figma-ink rounded-lg p-4 mb-4"
      onSubmit={(e) => { e.preventDefault(); onSubmit(); }}
    >
      <div className="text-caption uppercase font-bold mb-3">{editing.mode === 'add' ? 'New rule' : `Edit rule ${d.rule_id}`}</div>
      <div className="grid grid-cols-2 lg:grid-cols-5 gap-3 items-start">
        <div>
          <Label>Column <span className={`ml-1 px-1 rounded font-mono text-[10px] ${TYPE_TONE[f.type]}`}>{f.type}</span></Label>
          <select className={inputClass} value={d.field} onChange={(e) => onChange('field', e.target.value)}>
            {groups.map((g) => (
              <optgroup key={g} label={g}>
                {Object.values(fields).filter((x) => x.group === g).map((x) => {
                  const t = existingRule(rules, fields, x.key, self);
                  return <option key={x.key} value={x.key}>{shortField(x.key)} ({x.type}){t ? `  · has ${t.rule_id}` : ''}</option>;
                })}
              </optgroup>
            ))}
          </select>
          <div className="text-caption normal-case font-mono opacity-70 mt-1">{d.field}</div>
          {f.help && <div className="text-caption normal-case opacity-70 mt-0.5">{f.help}</div>}
        </div>
        <div>
          <Label>{f.type === 'number' ? 'Condition' : 'Filter'}</Label>
          <select className={inputClass} value={d.operator} onChange={(e) => onChange('operator', e.target.value)}>
            {f.ops.map((op) => <option key={op} value={op}>{OP_LABEL[f.type][op]}</option>)}
          </select>
        </div>
        <div>
          <Label>Value</Label>
          {valueInput}
        </div>
        <div>
          <Label>Rule ID</Label>
          <input
            className={inputClass}
            type="text"
            value={d.rule_id}
            disabled={editing.mode === 'edit'}
            autoComplete="off"
            onChange={(e) => onChange('rule_id', e.target.value.toUpperCase())}
          />
          <div className="text-caption normal-case opacity-70 mt-1">
            {editing.mode === 'edit' ? "The key in Flink's rule state: fixed once created." : !editing.idTouched && 'Suggested from the condition.'}
          </div>
        </div>
        <div>
          <Label>Action</Label>
          <Segmented options={['ALERT', 'BLOCK']} value={d.action} onChange={(v) => onChange('action', v)} tone={ACTION_BADGE} />
          <div className="text-caption normal-case opacity-70 mt-1">{d.action === 'BLOCK' ? 'Stops the transaction.' : 'Lets it through, queued for an analyst.'}</div>
          <label className="flex items-center gap-1.5 mt-2.5 text-body-sm">
            <input type="checkbox" checked={d.enabled} onChange={(e) => onChange('enabled', e.target.checked)} /> enabled
          </label>
        </div>
      </div>

      {taken && (
        <div className="flex items-center gap-3 mt-3 px-3 py-2.5 rounded-lg bg-figma-blockCream border border-[#e8d9a8] text-body-sm">
          <AlertTriangle className="w-4 h-4 shrink-0" />
          <div className="flex-1 space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <b>{shortField(d.field)} already has a rule:</b>
              <span className="font-mono">{taken.rule_id}</span>
              <Condition rule={taken} field={fields[taken.field]} />
              <ActionBadge action={taken.action} />
              {!taken.enabled && <span className="text-caption">(off)</span>}
            </div>
            <div className="text-caption normal-case opacity-80">
              A {f.type} column takes one rule: change its condition or action there instead of adding another. Text columns can have several rules.
            </div>
          </div>
          <button type="button" className="px-3.5 py-1.5 rounded-pill bg-figma-primary text-figma-onPrimary text-body-sm font-semibold" onClick={() => onEditExisting(taken)}>
            Edit {taken.rule_id}
          </button>
        </div>
      )}
      {editing.error && !taken && <div className="text-figma-accentMagenta text-body-sm mt-2">{editing.error}</div>}

      <div className="flex flex-wrap items-end justify-between gap-3 mt-3">
        <pre className="flex-1 min-w-[280px] m-0 bg-figma-surfaceSoft rounded-md px-2.5 py-2 text-caption font-mono normal-case whitespace-pre-wrap break-all" title="Message published to rules-updates">
          {JSON.stringify(message(d, f))}
        </pre>
        <div className="flex gap-2">
          <button type="button" className="px-3.5 py-1.5 rounded-pill border border-figma-ink text-body-sm font-semibold" onClick={onCancel}>Cancel</button>
          <button type="submit" disabled={!!taken || busy} className="px-3.5 py-1.5 rounded-pill bg-figma-primary text-figma-onPrimary text-body-sm font-semibold disabled:opacity-40">
            {editing.mode === 'add' ? 'Add & publish' : 'Save & publish'}
          </button>
        </div>
      </div>
    </form>
  );
}

export default function RuleEditor() {
  const [data, setData] = useState(null);   // { rules, fields }
  const [error, setError] = useState(null);
  const [editing, setEditing] = useState(null);
  const [confirmDelete, setConfirmDelete] = useState(null);
  const [feed, setFeed] = useState([]);      // what this session published to rules-updates, newest first
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    fetchJson('/rule-editor')
      .then((d) => setData({ rules: d.rules, fields: Object.fromEntries(d.fields.map((f) => [f.key, f])) }))
      .catch((e) => setError(e.message));
  }, []);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;
  const { rules, fields } = data;
  const active = rules.filter((r) => r.enabled).length;

  // every change returns the new rule set and whether Kafka took the message
  const run = async (what, method, path, body) => {
    setBusy(true);
    try {
      const res = await sendJson(method, path, body);
      setData((d) => ({ ...d, rules: res.rules }));
      const time = new Date().toLocaleTimeString('en-GB', { hour12: false });
      setFeed((f) => [{ time, what, message: res.message, published: res.published }, ...f].slice(0, 30));
      setError(res.published ? null : `Saved in the editor, but not published to Kafka: ${res.error}`);
      return true;
    } catch (e) {
      setError(e.message);
      return false;
    } finally {
      setBusy(false);
    }
  };

  const startAdd = () => {
    setConfirmDelete(null);
    setEditing({
      mode: 'add',
      idTouched: false,
      error: null,
      draft: { rule_id: 'SOURCE_ACCOUNT', field: 'source_account.source_account_id', operator: 'EQ', threshold: '', value: '', action: 'BLOCK', enabled: true },
    });
  };
  const startEdit = (r) => {
    setConfirmDelete(null);
    setEditing({ mode: 'edit', idTouched: true, error: null, draft: { value: '', ...r, threshold: r.threshold ?? '' } });
  };

  const change = (k, v) => setEditing((e) => {
    const d = { ...e.draft, [k]: v };
    if (k === 'field') {
      const f = fields[v];
      d.operator = f.ops[0];
      d.threshold = '';
      d.value = f.type === 'boolean' ? 'true' : f.options ? f.options[0] : '';
    }
    const idTouched = e.idTouched || k === 'rule_id';
    if (e.mode === 'add' && !idTouched) d.rule_id = suggestId(d, fields[d.field]);
    return { ...e, draft: d, idTouched, error: null };
  });

  const submit = async () => {
    const d = editing.draft;
    const f = fields[d.field];
    let problem = null;
    if (!/^[A-Z0-9_]{3,48}$/.test(d.rule_id)) problem = 'Rule ID: 3–48 characters, A–Z, 0–9 and _ only.';
    else if (editing.mode === 'add' && rules.some((r) => r.rule_id === d.rule_id)) problem = `Rule ID ${d.rule_id} already exists: edit that rule instead.`;
    else if (f.type === 'number' && (d.threshold === '' || !Number.isFinite(Number(d.threshold)))) problem = 'Enter a number.';
    else if (f.type !== 'number' && !String(d.value).trim()) problem = 'Enter the value to match.';
    if (problem) {
      setEditing((e) => ({ ...e, error: problem }));
      return;
    }
    const body = message(d, f);
    const ok = editing.mode === 'add'
      ? await run('add', 'POST', '/rule-editor', body)
      : await run('update', 'PUT', `/rule-editor/${d.rule_id}`, body);
    if (ok) setEditing(null);
  };

  const toggle = (r) => run(r.enabled ? 'disable' : 'enable', 'PUT', `/rule-editor/${r.rule_id}`, { ...r, enabled: !r.enabled });
  const remove = async (r) => { await run('delete', 'DELETE', `/rule-editor/${r.rule_id}`); setConfirmDelete(null); };
  const reset = async () => { if (await run('reset', 'POST', '/rule-editor/reset')) { setEditing(null); setConfirmDelete(null); } };

  return (
    <Card
      title="Fraud rules · Flink rule layer"
      icon={ShieldCheck}
      right={
        <span className="flex items-center gap-2.5">
          <span>{active} active · {rules.length - active} off</span>
          <button type="button" onClick={startAdd} disabled={!!editing} className="inline-flex items-center gap-1 px-3.5 py-1.5 rounded-pill bg-figma-primary text-figma-onPrimary font-sans text-body-sm font-semibold disabled:opacity-40">
            <Plus className="w-3.5 h-3.5" /> Add rule
          </button>
        </span>
      }
      subtitle={
        <>Each rule checks one column of every transaction. Changes are published to <span className="font-mono">rules-updates</span> and apply to the
        next transactions without restarting Flink, and the next generator run publishes this set. When several rules match, <b>BLOCK</b> wins over
        <b> ALERT</b>. Text matches ignore case. The rules live in the dashboard API: restarting it goes back to the 4 defaults.</>
      }
    >
      <ErrorBanner error={error} />
      {editing && (
        <RuleForm
          editing={editing}
          fields={fields}
          rules={rules}
          busy={busy}
          onChange={change}
          onCancel={() => setEditing(null)}
          onSubmit={submit}
          onEditExisting={startEdit}
        />
      )}

      {rules.length === 0 ? (
        <div className="text-center py-6 text-body-sm opacity-60">No rules: every transaction goes on to CEP and the ML model.</div>
      ) : (
        <table className="w-full text-body-sm">
          <thead>
            <tr className="text-left text-caption uppercase border-b border-figma-hairline">
              <th className="py-1.5 px-2 font-medium w-14">On</th>
              <th className="py-1.5 px-2 font-medium">Rule ID</th>
              <th className="py-1.5 px-2 font-medium">Condition</th>
              <th className="py-1.5 px-2 font-medium w-24">Action</th>
              <th className="py-1.5 px-2 w-40" />
            </tr>
          </thead>
          <tbody>
            {rules.map((r) => (
              <tr key={r.rule_id} className="border-b border-figma-hairlineSoft">
                <td className="py-2 px-2"><Switch on={r.enabled} onClick={() => toggle(r)} title={r.enabled ? 'Disable' : 'Enable'} /></td>
                <td className={`py-2 px-2 font-mono font-semibold ${r.enabled ? '' : 'opacity-45'}`}>{r.rule_id}</td>
                <td className={`py-2 px-2 ${r.enabled ? '' : 'opacity-45'}`}><Condition rule={r} field={fields[r.field]} /></td>
                <td className={`py-2 px-2 ${r.enabled ? '' : 'opacity-45'}`}><ActionBadge action={r.action} /></td>
                <td className="py-2 px-2 text-right">
                  {confirmDelete === r.rule_id ? (
                    <span className="inline-flex items-center gap-2 bg-figma-blockPink rounded-md px-2 py-1 text-caption">
                      Delete?
                      <button type="button" className="px-2.5 py-1 rounded-pill border border-figma-accentMagenta text-figma-accentMagenta font-semibold" onClick={() => remove(r)}>Delete</button>
                      <button type="button" className="px-2 py-1 font-semibold" onClick={() => setConfirmDelete(null)}>Cancel</button>
                    </span>
                  ) : (
                    <>
                      <button type="button" disabled={!!editing} className="px-2 py-1 font-semibold disabled:opacity-30" onClick={() => startEdit(r)}>Edit</button>
                      <button type="button" disabled={!!editing} className="px-2 py-1 font-semibold text-figma-accentMagenta disabled:opacity-30" onClick={() => setConfirmDelete(r.rule_id)}>Delete</button>
                    </>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      <div className="mt-3.5 pt-2.5 border-t border-figma-hairlineSoft">
        <div className="flex items-center justify-between">
          <span className="text-caption uppercase font-medium">Published to rules-updates</span>
          <button type="button" className="text-caption font-medium px-2 py-1" title="Restore the generator's 4 default rules" onClick={reset}>Reset to defaults</button>
        </div>
        {feed.length ? (
          <ol className="mt-1.5 max-h-32 overflow-auto font-mono text-caption normal-case leading-relaxed">
            {feed.map((m, i) => (
              <li key={i} className="truncate" title={m.message}>
                <span className="opacity-60">{m.time}</span> {m.what.padEnd(8)} {m.message}
                {!m.published && <span className="text-figma-accentMagenta"> · not published</span>}
              </li>
            ))}
          </ol>
        ) : (
          <div className="text-caption normal-case opacity-60 mt-1.5">Nothing published in this session yet.</div>
        )}
      </div>
    </Card>
  );
}
