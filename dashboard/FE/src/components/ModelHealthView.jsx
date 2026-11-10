import React from 'react';
import { calculateModelMetrics } from '../services/fraudEngine';
import { Cpu, Activity, ShieldCheck, CheckCircle, BarChart2, Zap, Award } from 'lucide-react';
import { ResponsiveContainer, LineChart, Line, XAxis, YAxis, Tooltip, CartesianGrid, Legend } from 'recharts';

export default function ModelHealthView({ modelTelemetry }) {
  const { confusionMatrix, systemStatsHistory, falsePositiveRatePct } = modelTelemetry;
  const metrics = calculateModelMetrics(confusionMatrix);

  const tp = confusionMatrix.truePositive;
  const fp = confusionMatrix.falsePositive;
  const tn = confusionMatrix.trueNegative;
  const fn = confusionMatrix.falseNegative;
  const total = tp + fp + tn + fn;

  return (
    <div className="space-y-3 font-sans">

      {/* Top Operational Metrics */}
      <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 gap-3">

        <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4">
          <div className="flex items-center justify-between text-figma-ink">
            <span className="text-caption uppercase font-medium">Precision</span>
            <Award className="w-4 h-4" />
          </div>
          <div className="text-card-title text-figma-ink mt-1 font-mono">{metrics.precision}%</div>
          <p className="text-caption font-sans mt-0.5 normal-case">TP / (TP + FP)</p>
        </div>

        <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4">
          <div className="flex items-center justify-between text-figma-ink">
            <span className="text-caption uppercase font-medium">Recall (Sensitivity)</span>
            <ShieldCheck className="w-4 h-4" />
          </div>
          <div className="text-card-title text-figma-ink mt-1 font-mono">{metrics.recall}%</div>
          <p className="text-caption font-sans mt-0.5 normal-case">TP / (TP + FN)</p>
        </div>

        <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4">
          <div className="flex items-center justify-between text-figma-ink">
            <span className="text-caption uppercase font-medium">F1-Score</span>
            <Activity className="w-4 h-4" />
          </div>
          <div className="text-card-title text-figma-ink mt-1 font-mono">{metrics.f1Score}%</div>
          <p className="text-caption font-sans mt-0.5 normal-case">Harmonic Mean</p>
        </div>

        <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4">
          <div className="flex items-center justify-between text-figma-ink">
            <span className="text-caption uppercase font-medium">ROC-AUC</span>
            <BarChart2 className="w-4 h-4" />
          </div>
          <div className="text-card-title text-figma-ink mt-1 font-mono">{metrics.rocAuc}</div>
          <p className="text-caption font-sans mt-0.5 normal-case">Discriminative Power</p>
        </div>

        <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4">
          <div className="flex items-center justify-between text-figma-ink">
            <span className="text-caption uppercase font-medium">False Positive Rate</span>
            <CheckCircle className="w-4 h-4" />
          </div>
          <div className="text-card-title text-figma-ink mt-1 font-mono">{falsePositiveRatePct}%</div>
          <p className="text-caption font-sans mt-0.5 normal-case">FP / (FP + TN)</p>
        </div>

      </div>

      {/* Confusion Matrix & Telemetry Chart */}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-3">

        {/* Confusion Matrix (color-block quadrants) */}
        <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
          <div>
            <div className="flex items-center justify-between mb-1.5">
              <div className="flex items-center space-x-1.5">
                <Cpu className="w-4 h-4 text-figma-ink" />
                <h3 className="text-body-sm font-bold text-figma-ink uppercase tracking-wide">
                  Confusion Matrix Heatmap
                </h3>
              </div>
              <span className="text-caption font-mono">Total: {total.toLocaleString()}</span>
            </div>
            <p className="text-caption mb-3 normal-case">
              Evaluates model decision policy (Predicted vs Ground Truth).
            </p>
          </div>

          <div className="grid grid-cols-2 gap-2.5 font-mono">

            <div className="bg-figma-blockMint rounded-lg p-3 text-center">
              <div className="text-caption text-figma-success uppercase font-bold">True Positive (TP)</div>
              <div className="text-card-title text-figma-success mt-0.5">{tp.toLocaleString()}</div>
              <div className="text-caption text-figma-success mt-0.5">{((tp / total) * 100).toFixed(1)}% (Correct Fraud)</div>
            </div>

            <div className="bg-figma-blockLilac rounded-lg p-3 text-center">
              <div className="text-caption text-figma-ink uppercase font-bold">True Negative (TN)</div>
              <div className="text-card-title text-figma-ink mt-0.5">{tn.toLocaleString()}</div>
              <div className="text-caption text-figma-ink mt-0.5">{((tn / total) * 100).toFixed(1)}% (Correct Safe)</div>
            </div>

            <div className="bg-figma-blockCream rounded-lg p-3 text-center">
              <div className="text-caption text-figma-ink uppercase font-bold">False Positive (FP)</div>
              <div className="text-card-title text-figma-ink mt-0.5">{fp.toLocaleString()}</div>
              <div className="text-caption text-figma-ink mt-0.5">{((fp / total) * 100).toFixed(1)}% (False Alarm)</div>
            </div>

            <div className="bg-figma-blockNavy rounded-lg p-3 text-center">
              <div className="text-caption text-figma-inverseInk uppercase font-bold">False Negative (FN)</div>
              <div className="text-card-title text-figma-inverseInk mt-0.5">{fn.toLocaleString()}</div>
              <div className="text-caption text-figma-inverseInk opacity-70 mt-0.5">{((fn / total) * 100).toFixed(1)}% (Missed Fraud)</div>
            </div>

          </div>

          <div className="mt-3 pt-2 border-t border-figma-hairlineSoft text-caption flex justify-between font-mono">
            <span>Model: XGBoost-v2.4</span>
            <span className="text-figma-success font-medium">Calibrated Policy</span>
          </div>
        </div>

        {/* Real-time System Telemetry Graph */}
        <div className="lg:col-span-2 bg-figma-canvas border border-figma-hairline rounded-lg p-4 flex flex-col justify-between">
          <div>
            <div className="flex items-center justify-between mb-1">
              <div className="flex items-center space-x-1.5">
                <Zap className="w-4 h-4 text-figma-ink" />
                <h3 className="text-body-sm font-bold text-figma-ink uppercase tracking-wide">
                  Real-Time Latency (ms) & Throughput (TPS) Telemetry
                </h3>
              </div>
              <span className="px-2.5 py-0.5 rounded-pill bg-figma-blockMint text-figma-success text-caption font-mono font-medium">
                SLA &lt; 50ms
              </span>
            </div>
          </div>

          <div className="h-60 w-full">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={systemStatsHistory} margin={{ top: 5, right: 15, left: -10, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e6e6e6" />
                <XAxis dataKey="time" stroke="#000000" fontSize={10} />
                <YAxis yAxisId="left" stroke="#000000" fontSize={10} unit=" ms" />
                <YAxis yAxisId="right" orientation="right" stroke="#1ea64a" fontSize={10} unit=" tps" />
                <Tooltip contentStyle={{ backgroundColor: '#ffffff', borderColor: '#e6e6e6', borderRadius: '8px', fontSize: '11px', boxShadow: '0 4px 16px rgba(0,0,0,0.06)' }} />
                <Legend wrapperStyle={{ fontSize: '11px' }} />
                <Line yAxisId="left" type="monotone" dataKey="latencyMs" name="Inference Latency (ms)" stroke="#000000" strokeWidth={2.5} dot={false} />
                <Line yAxisId="right" type="monotone" dataKey="tps" name="Throughput (TPS)" stroke="#1ea64a" strokeWidth={2.5} dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-2 pt-2 border-t border-figma-hairlineSoft flex justify-between text-caption font-mono">
            <span>Peak Velocity: 50.0 TPS</span>
            <span>Kafka Lag: 0.4s</span>
          </div>
        </div>

      </div>

    </div>
  );
}
