import { useCallback, useEffect, useRef } from 'react';

// Soft two-tone sine chime (C5 then E5), synthesized so no audio file is needed.
function playChime() {
  const AudioCtx = window.AudioContext || window.webkitAudioContext;
  if (!AudioCtx) return;
  const ctx = new AudioCtx();
  const now = ctx.currentTime;
  const tone = (freq, start, peak, end) => {
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = 'sine';
    osc.frequency.setValueAtTime(freq, now + start);
    gain.gain.setValueAtTime(0.001, now + start);
    gain.gain.linearRampToValueAtTime(peak, now + start + 0.02);
    gain.gain.exponentialRampToValueAtTime(0.0001, now + end);
    osc.connect(gain);
    gain.connect(ctx.destination);
    osc.start(now + start);
    osc.stop(now + end);
  };
  tone(523.25, 0, 0.05, 0.35);
  tone(659.25, 0.06, 0.04, 0.4);
}

// Plays the chime when the alert feed contains an alert that wasn't in the previous fetch.
export function useAlertChime(alerts, enabled) {
  const seen = useRef(null);
  const play = useCallback(() => {
    if (!enabled) return;
    try {
      playChime();
    } catch {
      // audio blocked by the browser: stay silent
    }
  }, [enabled]);

  useEffect(() => {
    if (!alerts) return;
    const ids = alerts.map((a) => a.tx_id);
    if (seen.current && ids.some((id) => !seen.current.has(id))) play();
    seen.current = new Set(ids);
  }, [alerts, play]);
}
