// ClickHouse returns UTC timestamps without a zone ("2026-11-10 04:11:59.046558")
export function parseTime(value) {
  if (!value) return null;
  return new Date(value.replace(' ', 'T').slice(0, 23) + 'Z');
}

export function fmtTime(value) {
  const d = parseTime(value);
  return d ? d.toLocaleTimeString('en-GB', { hour12: false }) : '—';
}

// Simulated (event) time: shown in UTC, the generator's clock, so 14:00 means 14:00 in the simulation
const SIM = { timeZone: 'UTC', hour12: false };

export function fmtSim(value) {
  const d = parseTime(value);
  return d ? d.toLocaleString('en-GB', { ...SIM, day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' }) : '—';
}

export function fmtAxisTime(value, bucketSeconds = 3600) {
  const d = parseTime(value);
  if (!d) return '';
  if (bucketSeconds >= 86400) return d.toLocaleDateString('en-GB', { ...SIM, day: '2-digit', month: '2-digit' });
  return d.toLocaleString('en-GB', { ...SIM, day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });
}

export function fmtBucket(seconds) {
  if (seconds >= 86400) return `${seconds / 86400}d`;
  if (seconds >= 3600) return `${seconds / 3600}h`;
  return `${seconds / 60}m`;
}

export function fmtVnd(n) {
  const v = Number(n) || 0;
  const abs = Math.abs(v);
  if (abs >= 1e9) return `${(v / 1e9).toFixed(2)}B ₫`;
  if (abs >= 1e6) return `${(v / 1e6).toFixed(1)}M ₫`;
  if (abs >= 1e3) return `${(v / 1e3).toFixed(0)}K ₫`;
  return `${v.toFixed(0)} ₫`;
}

export function fmtCompact(n) {
  const v = Number(n) || 0;
  if (v >= 1e9) return `${v / 1e9}B`;
  if (v >= 1e6) return `${v / 1e6}M`;
  if (v >= 1e3) return `${v / 1e3}K`;
  return `${v}`;
}

export const fmtNum = (n) => (Number(n) || 0).toLocaleString('en-US');

export function pct(part, whole, digits = 1) {
  return whole ? ((100 * part) / whole).toFixed(digits) : (0).toFixed(digits);
}

/** % change from previous to current, null when there is no previous period to compare with */
export function change(current, previous) {
  if (!previous) return null;
  return ((current - previous) / previous) * 100;
}

/** "ACC_14376" -> "ACC_**376", "BL_ACC_00212" -> "BL_ACC_**212" */
export function maskAccount(id) {
  if (!id) return '—';
  const match = id.match(/^(.*?)(\d+)$/);
  if (!match) return id;
  const [, prefix, digits] = match;
  return `${prefix}${'*'.repeat(Math.max(0, digits.length - 3))}${digits.slice(-3)}`;
}

export const DECISION_BADGE = {
  APPROVED: 'bg-figma-blockMint text-figma-success',
  ALERT: 'bg-figma-blockCream text-figma-ink',
  BLOCK: 'bg-figma-blockNavy text-figma-inverseInk',
};

export const COLORS = {
  approved: '#c8e6cd',
  approvedStroke: '#1ea64a',
  alert: '#ff3d8b',
  block: '#1f1d3d',
  rule: '#f3c9b6',
  ruleStroke: '#d98a66',
  cep: '#c5b0f4',
  missed: '#ff3d8b',
  grid: '#f1f1f1',
  ink: '#000000',
};

// decision colours for charts: pass / needs review / stopped
export const DECISION_COLORS = {
  approved: '#1ea64a',
  alert: '#f5a524',
  block: '#e5484d',
};

export const detectorColor = (detector) =>
  detector?.startsWith('CEP') ? COLORS.cep : detector?.startsWith('RULE') ? COLORS.rule : COLORS.approved;

// simulated time back from the run's latest event; 0 = the whole run
export const WINDOWS = [
  { label: 'Whole run', minutes: 0 },
  { label: '6h', minutes: 360 },
  { label: '1d', minutes: 1440 },
  { label: '7d', minutes: 10080 },
];
