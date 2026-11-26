import { useEffect, useState } from 'react';
import { generateTransaction, getInitialModelTelemetry } from './mockTelemetry';

// Simulated telemetry until the ML layer is re-enabled. Ticks only while the tab is visible,
// but the state lives in App so it survives tab switches.
export function useModelTelemetry(active) {
  const [telemetry, setTelemetry] = useState(getInitialModelTelemetry);

  useEffect(() => {
    if (!active) return undefined;
    const interval = setInterval(() => {
      const tx = generateTransaction(false, 0.05);
      setTelemetry((prev) => {
        const cm = { ...prev.confusionMatrix };
        if (tx.status === 'Blocked') cm.truePositive += 1;
        else if (tx.status === 'Challenge') cm.falsePositive += 1;
        else cm.trueNegative += 1;
        const time = new Date().toLocaleTimeString('en-US', { hour12: false, minute: '2-digit', second: '2-digit' });
        return {
          ...prev,
          totalEvaluated: prev.totalEvaluated + 1,
          confusionMatrix: cm,
          systemStatsHistory: [...prev.systemStatsHistory.slice(1), { time, latencyMs: tx.processingLatencyMs, tps: 5, fraudRatePct: 5 }],
        };
      });
    }, 200);
    return () => clearInterval(interval);
  }, [active]);

  return telemetry;
}
