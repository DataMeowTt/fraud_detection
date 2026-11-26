// Colours shared by charts and badges (Figma-inspired design tokens live in tailwind.config.js)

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
