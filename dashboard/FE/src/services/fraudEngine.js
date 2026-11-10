/**
 * Sentinel-XAI Fraud Ops Simulation Engine
 * Generates synthetic transactions, 4-Tier Risk Model classification,
 * PII masking, and color-block severity badge tokens.
 */

const LOCATIONS = [
  { city: 'New York, USA', lat: 40.7128, lng: -74.0060, region: 'US-EAST' },
  { city: 'London, UK', lat: 51.5074, lng: -0.1278, region: 'EU-WEST' },
  { city: 'Tokyo, Japan', lat: 35.6762, lng: 139.6503, region: 'AP-EAST' },
  { city: 'Singapore', lat: 1.3521, lng: 103.8198, region: 'AP-SOUTH' },
  { city: 'Zurich, Switzerland', lat: 47.3769, lng: 8.5417, region: 'EU-CENTRAL' },
  { city: 'San Francisco, USA', lat: 37.7749, lng: -122.4194, region: 'US-WEST' },
  { city: 'Dubai, UAE', lat: 25.2048, lng: 55.2708, region: 'ME-SOUTH' },
  { city: 'Sydney, Australia', lat: -33.8688, lng: 151.2093, region: 'AP-SOUTHEAST' },
  { city: 'Berlin, Germany', lat: 52.5200, lng: 13.4050, region: 'EU-CENTRAL' }
];

const MERCHANTS = [
  'Google Cloud Marketplace', 'Apple Online Direct', 'Binance Exchange', 'Coinbase Global',
  'Uber Technologies', 'Sephora Luxury', 'Nordstrom Retail', 'Global ATM Cash Out',
  'Stripe Checkout', 'Steam Digital Games', 'Delta Airlines Direct', 'Luxury Watches Int.'
];

const CHANNELS = ['ACH Transfer', 'Wire / SWIFT', 'Credit Card', 'P2P (Zelle/Venmo)', 'Crypto Gateway'];
const DEVICE_TYPES = ['iPhone 15 Pro (iOS 17.4)', 'MacBook Pro M3 (macOS 14)', 'Windows 11 PC (Chrome 122)', 'Samsung Galaxy S24 (Android 14)'];

let caseCounter = 89400;
let txCounter = 10001;

const getRandomItem = (arr) => arr[Math.floor(Math.random() * arr.length)];
const getRandomFloat = (min, max) => (Math.random() * (max - min) + min);
const getRandomInt = (min, max) => Math.floor(Math.random() * (max - min + 1)) + min;

/**
 * PII Masking Utilities
 */
export function maskAccountId(accId) {
  if (!accId) return 'ACC-****0000';
  const digits = accId.replace(/[^0-9]/g, '');
  const last4 = digits.length >= 4 ? digits.slice(-4) : '1521';
  return `ACC-****${last4}`;
}

export function maskIpAddress(ip) {
  if (!ip) return '192.168.***.***';
  const parts = ip.split('.');
  if (parts.length === 4) {
    return `${parts[0]}.${parts[1]}.***.***`;
  }
  return '192.168.***.***';
}

export function maskCardNumber(cardLast4 = '8812') {
  return `4532-****-****-${cardLast4}`;
}

/**
 * 4-Tier Risk Policy Categorization (Figma-inspired color-block badge system)
 * LOW (0-34%): Auto-Approve (block-mint / success ink)
 * MEDIUM (35-74%): Step-Up / Challenge / Review (block-cream / ink)
 * HIGH (75-89%): Block / Manual Review (block-coral / ink)
 * CRITICAL (90-100%): Auto-Block & Freeze (block-navy / inverse-ink)
 */
export function getRiskTierInfo(score) {
  if (score >= 90) {
    return {
      tier: 'CRITICAL',
      label: 'Critical Anomaly',
      status: 'Blocked',
      actionRecommendation: 'Auto-Block & Account Freeze',
      colorClass: 'text-figma-inverseInk bg-figma-blockNavy border-figma-blockNavy',
      badgeClass: 'bg-figma-blockNavy text-figma-inverseInk border border-figma-blockNavy',
      policyReason: 'Score exceeds Critical Anomaly Threshold (90-100%). High-probability fraud pattern detected; auto-blocked & account frozen.'
    };
  } else if (score >= 75) {
    return {
      tier: 'HIGH',
      label: 'High Risk',
      status: 'Blocked',
      actionRecommendation: 'Block & L2 Analyst Review',
      colorClass: 'text-figma-ink bg-figma-blockCoral border-figma-blockCoral',
      badgeClass: 'bg-figma-blockCoral text-figma-ink border border-figma-blockCoral',
      policyReason: 'Score exceeds High Risk Threshold (75-89%). Transaction blocked; queued for Senior Fraud Analyst (L2) investigation.'
    };
  } else if (score >= 35) {
    return {
      tier: 'MEDIUM',
      label: 'Medium Risk',
      status: 'Challenge',
      actionRecommendation: 'Step-Up Auth / Challenge',
      colorClass: 'text-figma-ink bg-figma-blockCream border-figma-blockCream',
      badgeClass: 'bg-figma-blockCream text-figma-ink border border-figma-blockCream',
      policyReason: 'Score triggers Step-Up Auth / Challenge (35-74%). Requires multi-factor authentication or manual analyst verification.'
    };
  } else {
    return {
      tier: 'LOW',
      label: 'Low Risk',
      status: 'Approved',
      actionRecommendation: 'Auto-Approve',
      colorClass: 'text-figma-success bg-figma-blockMint border-figma-blockMint',
      badgeClass: 'bg-figma-blockMint text-figma-success border border-figma-blockMint',
      policyReason: 'Score within safe threshold (0-34%). Auto-approved by Baseline Operational Risk Engine.'
    };
  }
}

/**
 * Generate synthetic Fraud Ops Transaction Case
 */
export function generateTransaction(forceFraud = false, targetFraudRate = 0.05) {
  const caseId = `CASE-${caseCounter++}`;
  const txId = `TX-${txCounter++}`;
  const timestamp = new Date().toLocaleTimeString('en-US', { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3 });
  
  const rawAccId = `ACC-${getRandomInt(1000, 9999)}`;
  const channel = getRandomItem(CHANNELS);
  const locationObj = getRandomItem(LOCATIONS);
  const merchant = getRandomItem(MERCHANTS);
  const device = getRandomItem(DEVICE_TYPES);
  const rawIp = `${getRandomInt(10, 210)}.${getRandomInt(1, 254)}.${getRandomInt(1, 254)}.${getRandomInt(1, 254)}`;
  const cardLast4 = `${getRandomInt(1000, 9999)}`;

  const isAnomaly = forceFraud || (Math.random() < targetFraudRate);
  
  let amount = 0;
  let fraudScore = 0;
  let triggeredRules = [];
  let velocity10m = getRandomInt(1, 4);
  let distanceDeltaKm = getRandomInt(5, 120);
  let timeDeltaSec = getRandomInt(120, 3600);

  if (isAnomaly) {
    const anomalyType = getRandomInt(1, 3);
    if (anomalyType === 1) {
      amount = parseFloat(getRandomFloat(3500, 18500).toFixed(2));
      velocity10m = getRandomInt(9, 18);
      distanceDeltaKm = getRandomInt(4200, 11500);
      timeDeltaSec = getRandomInt(8, 42);
      fraudScore = getRandomInt(90, 99);

      triggeredRules.push({ id: 'RULE-01', code: 'IMPOSSIBLE_TRAVEL', name: 'Impossible Travel / Geo-Anomaly', severity: 'CRITICAL', description: `Physical displacement of ${distanceDeltaKm}km in ${timeDeltaSec}s exceeds kinetic travel threshold.` });
      triggeredRules.push({ id: 'RULE-02', code: 'VELOCITY_EXCEEDED', name: 'Velocity Limit Exceeded', severity: 'HIGH', description: `${velocity10m} transactions initiated within 10-minute sliding window.` });
    } else if (anomalyType === 2) {
      amount = parseFloat(getRandomFloat(8200, 32000).toFixed(2));
      fraudScore = getRandomInt(76, 89);

      triggeredRules.push({ id: 'RULE-03', code: 'HIGH_AMOUNT_THRESHOLD', name: 'High Amount Deviation', severity: 'HIGH', description: `Amount $${amount.toLocaleString()} exceeds 99.5th percentile for account history.` });
      triggeredRules.push({ id: 'RULE-04', code: 'SUSPICIOUS_IP_TOR', name: 'TOR / Anonymizing Proxy', severity: 'CRITICAL', description: `Source IP flagged in bank threat intelligence proxy repository.` });
    } else {
      amount = parseFloat(getRandomFloat(1200, 4800).toFixed(2));
      fraudScore = getRandomInt(45, 72);

      triggeredRules.push({ id: 'RULE-05', code: 'NEW_DEVICE_FINGERPRINT', name: 'Unverified Hardware Device', severity: 'MEDIUM', description: `Unrecognized browser fingerprint for high-value ${channel}.` });
    }
  } else {
    amount = parseFloat(getRandomFloat(14.50, 680.00).toFixed(2));
    if (Math.random() < 0.08) {
      fraudScore = getRandomInt(35, 62);
      triggeredRules.push({ id: 'RULE-06', code: 'NEW_MERCHANT_CATEGORY', name: 'First-Time Merchant interaction', severity: 'LOW', description: `No prior transaction history registered with ${merchant}.` });
    } else {
      fraudScore = getRandomInt(2, 28);
    }
  }

  const riskInfo = getRiskTierInfo(fraudScore);
  const featureImportance = generateSHAPValues(amount, distanceDeltaKm, velocity10m, timeDeltaSec, fraudScore, isAnomaly);
  const processingLatencyMs = getRandomInt(11, 38);

  return {
    caseId,
    txId,
    timestamp,
    rawTime: new Date(),
    rawAccountId: rawAccId,
    maskedAccountId: maskAccountId(rawAccId),
    rawIpAddress: rawIp,
    maskedIpAddress: maskIpAddress(rawIp),
    cardLast4,
    maskedCardNumber: maskCardNumber(cardLast4),
    channel,
    amount,
    merchant,
    device,
    location: locationObj.city,
    region: locationObj.region,
    coordinates: [locationObj.lat, locationObj.lng],
    fraudScore,
    riskTier: riskInfo.tier,
    riskLabel: riskInfo.label,
    status: riskInfo.status,
    actionRecommendation: riskInfo.actionRecommendation,
    policyReason: riskInfo.policyReason,
    badgeClass: riskInfo.badgeClass,
    processingLatencyMs,
    triggeredRules,
    featureImportance,
    meta: {
      velocity10m,
      distanceDeltaKm,
      timeDeltaSec
    }
  };
}

/**
 * SHAP Feature Drivers
 */
function generateSHAPValues(amount, distanceKm, velocity, timeDelta, fraudScore, isAnomaly) {
  let amountImpact = (amount > 1000) ? Math.min(38, Math.floor(amount / 350)) : Math.floor((amount - 100) / 30);
  let distanceImpact = distanceKm > 500 ? Math.min(32, Math.floor(distanceKm / 250)) : -8;
  let velocityImpact = velocity > 4 ? Math.min(28, (velocity - 4) * 5) : -12;
  let timeDeltaImpact = timeDelta < 60 ? 22 : -6;
  let deviceRiskImpact = isAnomaly ? getRandomInt(16, 28) : getRandomInt(-14, -4);
  let merchantRiskImpact = isAnomaly ? getRandomInt(10, 18) : getRandomInt(-10, -2);
  let ipThreatImpact = isAnomaly ? getRandomInt(16, 32) : getRandomInt(-15, -5);

  const features = [
    { feature: 'Transaction Amount Deviation', contribution: amountImpact, direction: amountImpact >= 0 ? '↑' : '↓', description: `Amount $${amount.toLocaleString()}` },
    { feature: 'Geographic Displacement (km)', contribution: distanceImpact, direction: distanceImpact >= 0 ? '↑' : '↓', description: `${distanceKm} km location jump` },
    { feature: 'Transaction Velocity (10m)', contribution: velocityImpact, direction: velocityImpact >= 0 ? '↑' : '↓', description: `${velocity} txs in 10-min window` },
    { feature: 'Time Delta since Last Tx', contribution: timeDeltaImpact, direction: timeDeltaImpact >= 0 ? '↑' : '↓', description: `${timeDelta}s time elapsed` },
    { feature: 'Unrecognized Device Fingerprint', contribution: deviceRiskImpact, direction: deviceRiskImpact >= 0 ? '↑' : '↓', description: isAnomaly ? 'Unverified Hardware' : 'Known Device' },
    { feature: 'IP Threat & TOR Node Check', contribution: ipThreatImpact, direction: ipThreatImpact >= 0 ? '↑' : '↓', description: isAnomaly ? 'Flagged IP' : 'Residential ISP' },
    { feature: 'Merchant Risk Classification', contribution: merchantRiskImpact, direction: merchantRiskImpact >= 0 ? '↑' : '↓', description: 'Retail E-commerce' }
  ];

  return features.sort((a, b) => Math.abs(b.contribution) - Math.abs(a.contribution));
}

/**
 * Initial Model Telemetry
 */
export function getInitialModelTelemetry() {
  return {
    totalEvaluated: 14850,
    fraudLossPreventedDollars: 142500,
    slaBreachRatePct: 0.4,
    falsePositiveRatePct: 1.2,
    challengeQueueAgingMins: 4.2,
    confirmedFraudRatePct: 2.1,
    approvalRatePct: 94.2,
    blockRatePct: 3.7,
    kafkaLagSec: 0.4,
    confusionMatrix: {
      truePositive: 642,
      falsePositive: 38,
      trueNegative: 14080,
      falseNegative: 90
    },
    systemStatsHistory: Array.from({ length: 20 }, (_, i) => ({
      time: new Date(Date.now() - (20 - i) * 2000).toLocaleTimeString('en-US', { hour12: false, minute: '2-digit', second: '2-digit' }),
      latencyMs: getRandomInt(14, 32),
      tps: getRandomInt(12, 28),
      fraudRatePct: parseFloat(getRandomFloat(2.5, 5.8).toFixed(1))
    }))
  };
}

export function calculateModelMetrics(cm) {
  const { truePositive: tp, falsePositive: fp, trueNegative: tn, falseNegative: fn } = cm;
  const precision = tp + fp > 0 ? (tp / (tp + fp)) : 0;
  const recall = tp + fn > 0 ? (tp / (tp + fn)) : 0;
  const f1Score = precision + recall > 0 ? (2 * (precision * recall) / (precision + recall)) : 0;
  const accuracy = (tp + tn) / (tp + fp + tn + fn);
  const tpr = recall;
  const fpr = fp + tn > 0 ? (fp / (fp + tn)) : 0;
  const rocAuc = 0.5 + (tpr - fpr) / 2 + 0.44;

  return {
    precision: (precision * 100).toFixed(1),
    recall: (recall * 100).toFixed(1),
    f1Score: (f1Score * 100).toFixed(1),
    accuracy: (accuracy * 100).toFixed(1),
    rocAuc: Math.min(0.99, Math.max(0.85, rocAuc)).toFixed(3)
  };
}
