# Athena (Trino SQL) over the Iceberg tables, workgroup fraud-detection. Credentials: AWS_PROFILE on the laptop.
import argparse
from datetime import datetime, timedelta, timezone

from pyathena import connect

from src.settings import ATHENA_WORKGROUP, AWS_REGION, GLUE_DATABASE, real_to_sim, sim_to_real

# Without --real-start/--real-end, produced_at (the partition column) of a run is guessed as sim_to_real(event time):
# right only for runs on the default START_DATE (the run starts up to a minute before it maps to, and ticks may fall
# behind). Wide margins only cost a few extra hour partitions.
REAL_MARGIN_BEFORE = timedelta(hours=1)
REAL_MARGIN_AFTER = timedelta(hours=6)
# With them (printed by src.main, needed for a custom GEN_START_DATE): produced_at is stamped at send time
REAL_MARGIN = timedelta(minutes=1)


def query(sql: str, params: dict | None = None) -> list[tuple]:
    with connect(work_group=ATHENA_WORKGROUP, region_name=AWS_REGION, schema_name=GLUE_DATABASE) as conn:
        cursor = conn.cursor()
        cursor.execute(sql, params)
        return cursor.fetchall()


def run_window(args: argparse.Namespace) -> dict:
    """Query parameters of a run: its simulated window, and the produced_at window that prunes partitions.
    In UTC: pyathena renders a datetime as TIMESTAMP '...' without its offset, read as UTC by Athena."""
    window = {
        "sim_start": args.start, "sim_end": args.end,
        "real_start": (args.real_start - REAL_MARGIN if args.real_start
                       else sim_to_real(args.start) - REAL_MARGIN_BEFORE),
        "real_end": (args.real_end + REAL_MARGIN if args.real_end
                     else sim_to_real(args.end) + REAL_MARGIN_AFTER),
    }
    return {k: v.astimezone(timezone.utc) for k, v in window.items()}


def utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def window_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--start", type=utc, required=True,
                        help="simulated start of the run (ISO, printed by src.main at the end of a run)")
    parser.add_argument("--end", type=utc, default=None,
                        help="simulated end of the run (default: the simulated clock now)")
    parser.add_argument("--real-start", type=utc, default=None,
                        help="wall clock of the run's first tx (printed by src.main); default: derived from --start")
    parser.add_argument("--real-end", type=utc, default=None,
                        help="wall clock of the run's end (printed by src.main); default: derived from --end")
    return parser


def parse_window(parser: argparse.ArgumentParser) -> dict:
    args = parser.parse_args()
    if args.end is None:
        args.end = real_to_sim(datetime.now(timezone.utc))
    return run_window(args)
