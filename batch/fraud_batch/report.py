"""Daily insight report: pure functions from Gold mart rows (pandas) to the report context and HTML.

Every number is computed here; the template only lays them out. `history` frames hold the previous batch
days with data (up to 7) and serve as the baseline ("7 ngày trước").
"""
from datetime import date
from pathlib import Path

import pandas as pd
from jinja2 import Environment, FileSystemLoader, select_autoescape

from fraud_batch.domain import INTENDED_LAYER

SLA_MS = 1000
PSI_ALERT = 0.25
NULL_RATE_ALERT = 0.2
RECALL_DROP_PTS = 5.0
MIN_FRAUD_FOR_RATE = 20      # a pattern/hour needs this many fraud txs before its recall is ranked
MIN_ACCOUNTS_FOR_RATE = 20   # same for a customer segment
TOP_N = 5

MARTS = [
    "mart_detection_daily", "mart_hourly_profile", "mart_ml_threshold", "mart_feature_drift",
    "mart_mule_receivers", "mart_segment_risk", "mart_ops_hourly", "mart_data_quality",
]


# ── formatting (Vietnamese conventions: 1.234.567 and 12,3%) ───────────────────────────────────────
def fmt_int(x) -> str:
    return "–" if x is None or pd.isna(x) else f"{int(round(x)):,}".replace(",", ".")


def fmt_pct(x, digits: int = 2) -> str:
    return "–" if x is None or pd.isna(x) else f"{x * 100:.{digits}f}%".replace(".", ",")


def fmt_vnd(x) -> str:
    if x is None or pd.isna(x):
        return "–"
    for unit, size in (("tỷ", 1e9), ("triệu", 1e6)):
        if abs(x) >= size:
            return f"{x / size:.1f} {unit} ₫".replace(".", ",")
    return f"{fmt_int(x)} ₫"


def fmt_delta_pts(cur, base) -> str:
    if cur is None or base is None or pd.isna(cur) or pd.isna(base):
        return ""
    d = (cur - base) * 100
    return f"{'+' if d >= 0 else ''}{d:.2f} điểm".replace(".", ",")


def ratio(a, b):
    return a / b if b else None


# ── sections ─────────────────────────────────────────────────────────────────────────────────────────
def kpis(det: pd.DataFrame) -> dict:
    s = det[["n_tx", "n_fraud", "tp", "fp", "fn", "tn", "n_wrong_layer", "amount_fraud_blocked",
             "amount_fraud_alerted", "amount_fraud_leaked", "amount_normal_blocked"]].sum()
    return {
        "n_tx": s.n_tx, "n_fraud": s.n_fraud, "fraud_rate": ratio(s.n_fraud, s.n_tx),
        "recall": ratio(s.tp, s.tp + s.fn), "precision": ratio(s.tp, s.tp + s.fp), "fpr": ratio(s.fp, s.fp + s.tn),
        "n_alerts": s.tp + s.fp, "n_wrong_layer": s.n_wrong_layer,
        "amount_fraud_blocked": s.amount_fraud_blocked, "amount_fraud_alerted": s.amount_fraud_alerted,
        "amount_fraud_leaked": s.amount_fraud_leaked, "amount_normal_blocked": s.amount_normal_blocked,
    }


def pattern_recall(det: pd.DataFrame) -> pd.DataFrame:
    fraud = det[det.fraud_pattern != "NONE"]
    if fraud.empty:
        return pd.DataFrame(columns=["fraud_pattern", "layer", "n_fraud", "tp", "fn", "recall"])
    g = fraud.groupby("fraud_pattern")[["n_fraud", "tp", "fn"]].sum().reset_index()
    g["layer"] = g.fraud_pattern.map(INTENDED_LAYER)
    g["recall"] = g.tp / (g.tp + g.fn).where(lambda x: x > 0)
    return g


def layer_recall(det: pd.DataFrame, layer: str):
    p = pattern_recall(det)
    p = p[p.layer == layer]
    return ratio(p.tp.sum(), p.tp.sum() + p.fn.sum()) if not p.empty else None


def weakest_patterns(det: pd.DataFrame, hist: pd.DataFrame) -> list[dict]:
    cur = pattern_recall(det)
    base = pattern_recall(hist).set_index("fraud_pattern")["recall"] if not hist.empty else pd.Series(dtype=float)
    cur = cur[cur.n_fraud >= MIN_FRAUD_FOR_RATE].sort_values("recall").head(3)
    return [{"pattern": r.fraud_pattern, "layer": r.layer, "n_fraud": fmt_int(r.n_fraud),
             "recall": fmt_pct(r.recall), "delta": fmt_delta_pts(r.recall, base.get(r.fraud_pattern))}
            for r in cur.itertuples()]


def hours(prof: pd.DataFrame) -> dict:
    g = prof.groupby("sim_hour")[["n_tx", "n_fraud", "tp", "fn"]].sum().reset_index()
    g["fraud_rate"] = g.n_fraud / g.n_tx
    g["recall"] = g.tp / (g.tp + g.fn).where(lambda x: x > 0)
    peak = g.sort_values("fraud_rate", ascending=False).head(3)
    weak = g[g.n_fraud >= MIN_FRAUD_FOR_RATE].sort_values("recall").head(3)
    return {
        "peak": [{"hour": f"{int(r.sim_hour):02d}h", "fraud_rate": fmt_pct(r.fraud_rate)} for r in peak.itertuples()],
        "weak": [{"hour": f"{int(r.sim_hour):02d}h", "recall": fmt_pct(r.recall)} for r in weak.itertuples()],
    }


def ml_section(thr: pd.DataFrame, det: pd.DataFrame, hist_det: pd.DataFrame) -> dict:
    best = thr.sort_values("f1", ascending=False).head(1)
    shown = thr[thr.threshold.round(2).isin([0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9])].sort_values("threshold")
    return {
        "recall": layer_recall(det, "ML"),
        "baseline_recall": layer_recall(hist_det, "ML") if not hist_det.empty else None,
        "best": None if best.empty else {
            "threshold": f"{best.threshold.iloc[0]:.2f}", "precision": fmt_pct(best.precision.iloc[0]),
            "recall": fmt_pct(best.recall.iloc[0]), "f1": f"{best.f1.iloc[0]:.3f}"},
        "table": [{"threshold": f"{r.threshold:.1f}", "precision": fmt_pct(r.precision), "recall": fmt_pct(r.recall),
                   "alerts": fmt_int(r.tp + r.fp)} for r in shown.itertuples()],
    }


def drift_section(drift: pd.DataFrame) -> list[dict]:
    bad = drift[(drift.psi > PSI_ALERT) | (drift.null_rate > NULL_RATE_ALERT)]
    bad = bad.sort_values(["psi", "null_rate"], ascending=False)
    return [{"feature": r.feature, "psi": "–" if pd.isna(r.psi) else f"{r.psi:.3f}",
             "null_rate": fmt_pct(r.null_rate, 1), "mean": "–" if pd.isna(r.mean) else f"{r.mean:.3g}"}
            for r in bad.itertuples()]


def mule_section(mules: pd.DataFrame) -> list[dict]:
    m = mules[mules.n_fraud > 0].sort_values(["n_victims", "amount_fraud"], ascending=False).head(TOP_N)
    return [{"account": r.account_id, "victims": fmt_int(r.n_victims), "senders": fmt_int(r.n_senders),
             "amount_fraud": fmt_vnd(r.amount_fraud), "leaked": fmt_vnd(r.amount_fraud_leaked),
             "caught": fmt_pct(ratio(r.n_flagged, r.n_received), 0), "pool": "có" if r.is_pool_account else "không"}
            for r in m.itertuples()]


def segment_section(seg: pd.DataFrame) -> dict:
    keys = ["persona", "kyc_level", "age_bucket"]
    g = seg.groupby(keys)[["n_accounts", "n_tx", "n_victims", "amount_lost", "n_false_alarm"]].sum().reset_index()
    g = g[g.n_accounts >= MIN_ACCOUNTS_FOR_RATE]
    g["victim_rate"] = g.n_victims / g.n_accounts
    g["false_alarm_rate"] = g.n_false_alarm / g.n_tx

    def name(r):
        return f"{r.persona} · KYC {r.kyc_level} · tuổi TK {r.age_bucket}"
    return {
        "targeted": [{"segment": name(r), "rate": fmt_pct(r.victim_rate), "lost": fmt_vnd(r.amount_lost)}
                     for r in g.sort_values("victim_rate", ascending=False).head(3).itertuples()],
        "false_alarm": [{"segment": name(r), "rate": fmt_pct(r.false_alarm_rate, 3)}
                        for r in g.sort_values("false_alarm_rate", ascending=False).head(3).itertuples()],
    }


def ops_section(ops: pd.DataFrame, dq: pd.DataFrame) -> dict:
    decided = ops[ops.decided_by != "NO_DECISION"]
    worst = decided.sort_values("p99_ms", ascending=False).head(1)
    over = decided.n_over_sla.sum()
    dlq = dq[dq.source == "DLQ"]
    warn = dq[(dq.source == "CHECK") & (~dq.passed.astype(bool))]
    return {
        "worst_p99_ms": None if worst.empty else float(worst.p99_ms.iloc[0]),
        "worst_hour": None if worst.empty else f"{int(worst.real_hour.iloc[0]):02d}h",
        "worst_layer": None if worst.empty else worst.decided_by.iloc[0],
        "n_over_sla": over, "over_sla_rate": ratio(over, decided.n_tx.sum()),
        "dlq_total": dlq.value.sum(),
        "dlq": [{"name": r.name, "count": fmt_int(r.value)} for r in dlq.sort_values("value", ascending=False).itertuples()],
        "failed_checks": [{"name": r.name, "level": r.level, "value": f"{r.value:.4g}",
                           "threshold": "–" if pd.isna(r.threshold) else f"{r.threshold:.4g}"}
                          for r in warn.itertuples()],
    }


def recommendations(k, kb, ml, drift, ops) -> list[str]:
    out = []
    if kb and k["recall"] is not None and kb["recall"] is not None and (kb["recall"] - k["recall"]) * 100 > RECALL_DROP_PTS:
        out.append(f"Recall tổng giảm {fmt_delta_pts(k['recall'], kb['recall'])} so với 7 ngày trước: "
                   "xem các pattern yếu nhất ở mục 2.")
    ml_drop = (ml["baseline_recall"] is not None and ml["recall"] is not None
               and (ml["baseline_recall"] - ml["recall"]) * 100 > RECALL_DROP_PTS)
    if ml_drop or any(d["psi"] != "–" and float(d["psi"]) > PSI_ALERT for d in drift):
        out.append("Model ML có dấu hiệu suy giảm (recall ML giảm hoặc feature drift PSI > 0,25): "
                   "cân nhắc retrain bằng ml_training_set.")
    if kb and k["fpr"] and kb["fpr"] and k["fpr"] > kb["fpr"] * 1.5 and (k["fpr"] - kb["fpr"]) > 0.001:
        out.append(f"Tỉ lệ chặn nhầm tăng từ {fmt_pct(kb['fpr'], 3)} lên {fmt_pct(k['fpr'], 3)}: "
                   "rà soát luật và ngưỡng ML.")
    if k["n_wrong_layer"]:
        out.append(f"{fmt_int(k['n_wrong_layer'])} giao dịch gian lận bị bắt ở tầng khác tầng được thiết kế: "
                   "kiểm tra chỗ chồng lấn giữa Rules / CEP / ML.")
    if ops["worst_p99_ms"] is not None and ops["worst_p99_ms"] > SLA_MS:
        out.append(f"Độ trễ p99 đạt {fmt_int(ops['worst_p99_ms'])} ms lúc {ops['worst_hour']} "
                   f"(tầng {ops['worst_layer']}), vượt SLA {SLA_MS} ms: kiểm tra tài nguyên Flink.")
    if ops["dlq_total"] or ops["failed_checks"]:
        out.append(f"Chất lượng dữ liệu: {fmt_int(ops['dlq_total'])} bản ghi DLQ, "
                   f"{len(ops['failed_checks'])} luật kiểm tra không đạt (mục 6).")
    return out or ["Không có điểm bất thường cần xử lý."]


def build_context(day: date, cur: dict[str, pd.DataFrame], hist: dict[str, pd.DataFrame], history_days: list) -> dict:
    det = cur["mart_detection_daily"]
    if det.empty:
        return {"day": day.isoformat(), "has_data": False,
                "headline": f"Ngày {day:%d/%m/%Y}: không có giao dịch nào được xử lý."}
    hist_det = hist["mart_detection_daily"]
    k = kpis(det)
    kb = kpis(hist_det) if not hist_det.empty else None
    ml = ml_section(cur["mart_ml_threshold"], det, hist_det)
    drift = drift_section(cur["mart_feature_drift"])
    ops = ops_section(cur["mart_ops_hourly"], cur["mart_data_quality"])
    weak = weakest_patterns(det, hist_det)
    hrs = hours(cur["mart_hourly_profile"])
    sim_dates = det.sim_date

    highlights = [
        f"{fmt_int(k['n_tx'])} giao dịch, {fmt_int(k['n_fraud'])} gian lận ({fmt_pct(k['fraud_rate'])}).",
        f"Bắt được {fmt_pct(k['recall'])} gian lận {fmt_delta_pts(k['recall'], kb and kb['recall'])}".rstrip() +
        f"; {fmt_pct(k['precision'])} cảnh báo là gian lận thật.",
        f"Chặn {fmt_vnd(k['amount_fraud_blocked'])} tiền gian lận, lọt {fmt_vnd(k['amount_fraud_leaked'])}.",
    ]
    if weak:
        highlights.append(f"Pattern yếu nhất: {weak[0]['pattern']} (recall {weak[0]['recall']}).")
    if drift:
        highlights.append(f"{len(drift)} feature ML bất thường (drift hoặc thiếu dữ liệu).")

    def kpi_row(label, key, fmt, delta=True):
        base = kb[key] if kb else None
        return {"label": label, "value": fmt(k[key]), "baseline": fmt(base) if kb else "–",
                "delta": fmt_delta_pts(k[key], base) if delta else ""}

    return {
        "day": day.isoformat(), "has_data": True,
        "headline": f"Ngày {day:%d/%m/%Y}: recall {fmt_pct(k['recall'])}, lọt {fmt_vnd(k['amount_fraud_leaked'])}",
        "sim_range": f"{sim_dates.min():%d/%m/%Y} – {sim_dates.max():%d/%m/%Y} ({sim_dates.nunique()} ngày mô phỏng)",
        "history_days": ", ".join(f"{d:%d/%m}" for d in history_days) or "chưa có",
        "highlights": highlights,
        "kpis": [
            kpi_row("Recall (tỉ lệ gian lận bị bắt)", "recall", fmt_pct),
            kpi_row("Precision (cảnh báo là gian lận thật)", "precision", fmt_pct),
            kpi_row("Tỉ lệ chặn/cảnh báo nhầm (FPR)", "fpr", lambda x: fmt_pct(x, 3)),
            kpi_row("Tiền gian lận đã chặn", "amount_fraud_blocked", fmt_vnd, False),
            kpi_row("Tiền gian lận chỉ cảnh báo", "amount_fraud_alerted", fmt_vnd, False),
            kpi_row("Tiền gian lận lọt", "amount_fraud_leaked", fmt_vnd, False),
            kpi_row("Tiền của khách bình thường bị chặn", "amount_normal_blocked", fmt_vnd, False),
        ],
        "weak_patterns": weak, "n_wrong_layer": fmt_int(k["n_wrong_layer"]), "hours": hrs,
        "ml": {**ml, "recall_fmt": fmt_pct(ml["recall"]), "delta": fmt_delta_pts(ml["recall"], ml["baseline_recall"])},
        "drift": drift, "mules": mule_section(cur["mart_mule_receivers"]),
        "segments": segment_section(cur["mart_segment_risk"]),
        "ops": {**ops, "worst_p99": fmt_int(ops["worst_p99_ms"]), "over_sla": fmt_int(ops["n_over_sla"]),
                "over_sla_rate": fmt_pct(ops["over_sla_rate"], 3), "dlq_total_fmt": fmt_int(ops["dlq_total"])},
        "recommendations": recommendations(k, kb, ml, drift, ops),
        "row": {"n_tx": int(k["n_tx"]), "n_fraud": int(k["n_fraud"]), "recall": k["recall"],
                "precision": k["precision"], "fpr": k["fpr"], "amount_fraud_blocked": int(k["amount_fraud_blocked"]),
                "amount_fraud_leaked": int(k["amount_fraud_leaked"]), "worst_p99_ms": ops["worst_p99_ms"]},
    }


def render(ctx: dict) -> str:
    env = Environment(loader=FileSystemLoader(Path(__file__).parent / "templates"),
                      autoescape=select_autoescape(["html", "j2"]))
    return env.get_template("daily_report.html.j2").render(**ctx)
