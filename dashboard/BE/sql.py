# SQL fragments shared by the routes. `t` = decision_transactions, `g` = raw_transactions (ground truth).

# Which detector produced a decision: CEP pattern, rule, or none
DETECTOR = """multiIf(
    t.cep_pattern IS NOT NULL, concat('CEP · ', t.cep_pattern),
    t.rule_hit IS NOT NULL, concat('RULE · ', t.rule_hit),
    'NONE')"""

IN_WINDOW = "t.event_time BETWEEN {sim_from:DateTime64(3)} AND {sim_to:DateTime64(3)}"
FLAGGED = "t.decision != 'APPROVED'"
BUCKET = "toStartOfInterval(t.event_time, INTERVAL {bucket:UInt32} SECOND)"

# zero-fills empty buckets so charts span the whole window instead of only the buckets that had data
FILL_BUCKETS = """WITH FILL
    FROM toStartOfInterval({sim_from:DateTime64(3)}, INTERVAL {bucket:UInt32} SECOND)
    TO toStartOfInterval({sim_to:DateTime64(3)}, INTERVAL {bucket:UInt32} SECOND) + toIntervalSecond({bucket:UInt32})
    STEP toIntervalSecond({bucket:UInt32})"""
