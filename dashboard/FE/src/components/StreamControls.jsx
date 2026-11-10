import React from 'react';
import { Play, Pause, AlertOctagon, CheckCircle2, RotateCcw, Download, Gauge, Sliders } from 'lucide-react';

export default function StreamControls({
  isStreaming,
  setIsStreaming,
  tps,
  setTps,
  fraudRatePct,
  setFraudRatePct,
  onInjectFraud,
  onInjectNormal,
  onClearStream,
  onExportCsv
}) {
  return (
    <div className="bg-figma-canvas border border-figma-hairline rounded-lg p-3.5 text-body-sm font-sans">
      <div className="flex flex-col lg:flex-row items-start lg:items-center justify-between gap-3">

        {/* Stream Actions */}
        <div className="flex flex-wrap items-center gap-2">
          <button
            onClick={() => setIsStreaming(!isStreaming)}
            className="flex items-center space-x-1.5 px-4 py-2 rounded-pill font-medium text-body-sm bg-figma-primary text-figma-onPrimary transition-opacity hover:opacity-80"
          >
            {isStreaming ? (
              <>
                <Pause className="w-3.5 h-3.5" />
                <span>Pause Stream</span>
              </>
            ) : (
              <>
                <Play className="w-3.5 h-3.5" />
                <span>Resume Stream</span>
              </>
            )}
          </button>

          <button
            onClick={onInjectFraud}
            className="flex items-center space-x-1.5 px-4 py-2 rounded-pill font-medium text-body-sm bg-figma-blockCoral text-figma-ink transition-opacity hover:opacity-80"
          >
            <AlertOctagon className="w-3.5 h-3.5" />
            <span>Inject Anomaly Pattern</span>
          </button>

          <button
            onClick={onInjectNormal}
            className="flex items-center space-x-1.5 px-4 py-2 rounded-pill font-medium text-body-sm bg-figma-canvas text-figma-ink border border-figma-hairline transition-colors hover:bg-figma-surfaceSoft"
          >
            <CheckCircle2 className="w-3.5 h-3.5" />
            <span>Inject Normal Baseline</span>
          </button>
        </div>

        {/* Sliders */}
        <div className="flex flex-wrap items-center gap-4 bg-figma-surfaceSoft px-4 py-2 rounded-lg border border-figma-hairline">
          <div className="flex items-center space-x-2.5 min-w-[170px]">
            <Gauge className="w-4 h-4 text-figma-ink" />
            <div className="flex-1 font-mono">
              <div className="flex justify-between text-caption uppercase">
                <span>Rate:</span>
                <span className="font-bold">{tps} TPS</span>
              </div>
              <input
                type="range"
                min="1"
                max="50"
                value={tps}
                onChange={(e) => setTps(Number(e.target.value))}
                className="w-full h-1.5 bg-figma-hairline rounded-pill appearance-none cursor-pointer accent-figma-primary"
              />
            </div>
          </div>

          <div className="flex items-center space-x-2.5 min-w-[170px]">
            <Sliders className="w-4 h-4 text-figma-ink" />
            <div className="flex-1 font-mono">
              <div className="flex justify-between text-caption uppercase">
                <span>Simulated Anomaly:</span>
                <span className="font-bold">{fraudRatePct}%</span>
              </div>
              <input
                type="range"
                min="0"
                max="20"
                step="1"
                value={fraudRatePct}
                onChange={(e) => setFraudRatePct(Number(e.target.value))}
                className="w-full h-1.5 bg-figma-hairline rounded-pill appearance-none cursor-pointer accent-figma-primary"
              />
            </div>
          </div>
        </div>

        {/* Reset & Export */}
        <div className="flex items-center space-x-2">
          <button
            onClick={onClearStream}
            className="w-9 h-9 flex items-center justify-center rounded-full bg-figma-surfaceSoft hover:bg-figma-hairlineSoft text-figma-ink border border-figma-hairline"
            title="Clear Stream History"
          >
            <RotateCcw className="w-4 h-4" />
          </button>
          <button
            onClick={onExportCsv}
            className="flex items-center space-x-1.5 px-4 py-2 rounded-pill bg-figma-canvas hover:bg-figma-surfaceSoft text-figma-ink border border-figma-hairline text-body-sm font-medium"
          >
            <Download className="w-3.5 h-3.5" />
            <span>Export CSV</span>
          </button>
        </div>

      </div>
    </div>
  );
}
