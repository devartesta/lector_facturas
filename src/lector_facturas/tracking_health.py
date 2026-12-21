"""Read-only check of the three-hour shipping worker and SL first-delivery dates."""
import argparse
import hashlib
import json
import os
from datetime import date, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row

from .sales_dispatch import enrich_dispatch
from .settings import _load_dotenv_file


MADRID = ZoneInfo("Europe/Madrid")


def cycle_health(run, now):
    start = run["started_at"]
    stats = run["stats"]
    duration = (run["finished_at"] or now) - start
    alerts = []
    utc = now.astimezone(timezone.utc)
    slot = utc.replace(hour=utc.hour // 3 * 3, minute=0, second=0, microsecond=0)
    if start < slot and utc >= slot + timedelta(minutes=15):
        alerts.append("missing_cycle")
    if run["status"] == "running":
        if duration > timedelta(minutes=135):
            alerts.append("overdue")
    elif run["status"] not in ("completed", "completed_with_errors", "partial"):
        alerts.append(run["status"])
    else:
        if stats.get("deferred") or run["status"] == "partial":
            alerts.append("backlog")
        if (stats.get("processed", 0) + stats.get("deferred", 0) != stats.get("eligible_orders")
                or "deferred" not in stats):
            alerts.append("inconsistent_counts")
    return dict(id=run["id"], start=start.astimezone(MADRID).isoformat(timespec="minutes"),
                minutes=round(duration.total_seconds()/60, 1), status=run["status"], alerts=alerts,
                **{k: stats.get(k) for k in ("eligible_orders", "processed", "deferred", "failed")})


def coverage(rows):
    # Compare like with like: changing membership invalidates a direct trend.
    names = sorted(r["order_name"] for r in rows)
    missing = [r for r in rows if not r["delivered_on"]]
    flagged = [r for r in missing if r["customer_status"] in ("delivered", "picked_up")]
    returns = sum(r["return_signal"] for r in flagged)
    return dict(orders=len(rows), dated=len(rows)-len(missing), undated=len(missing),
                cohort=hashlib.sha256("\n".join(names).encode()).hexdigest()[:16],
                delivered_without_date=len(flagged), with_return_signal=returns,
                review_without_return=len(flagged)-returns,
                undated_with_error=sum(r["has_error"] for r in missing))


def inspect_tracking(conn, through=None):
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    now = conn.execute("SELECT now() AS stamp").fetchone()["stamp"]
    today = now.astimezone(MADRID).date()
    period = today.strftime("%Y%m")
    if through and (through > today or through.strftime("%Y%m") != period):
        raise ValueError("Cutoff must be in the current month and not in the future")
    run = conn.execute("""
        SELECT id,started_at,finished_at,status,stats_json::jsonb AS stats
        FROM gls_tracking.hourly_tracking_runs ORDER BY id DESC LIMIT 1
    """).fetchone()
    result = {"period": period, "cycle": cycle_health(run, now) if run else {"alerts":["no_runs"]}}
    rows = conn.execute("""
        SELECT b.order_name, h.order_id, to_date(m.order_date,'DD/MM/YYYY') AS ordered,
               h.last_error IS NOT NULL AS has_error,
               h.last_result_json::jsonb->>'customer_status' AS customer_status
        FROM sales.pyg_book_balances b
        LEFT JOIN sales.pyg_order_metadata m USING(period,company,order_name,calculation_id)
        LEFT JOIN gls_tracking.hourly_tracking_orders h
          ON h.order_id='gid://shopify/Order/'||m.order_id
        WHERE b.company='SL' AND b.period=%(period)s AND b.gross>0
          AND NOT EXISTS (SELECT FROM finance.sales_period_freezes
                          WHERE period_yyyymm=b.period AND company_code=b.company)
          AND NOT EXISTS (SELECT FROM sales.period_closes
                          WHERE period=b.period AND company=b.company)
    """, {"period": period}).fetchall()
    if not rows or any(not r["ordered"] for r in rows) or len({r["order_name"] for r in rows}) != len(rows):
        result["coverage_alert"] = "no_open_or_incomplete_book"
        return result
    enrich_dispatch(conn, rows, live=True)
    sales = [r for r in rows if not r["cancelled_on"]]
    # No order index on tracking_targets: check exceptions together, not per sale.
    flagged = [r for r in sales if not r["delivered_on"] and r["customer_status"] in ("delivered", "picked_up")]
    if flagged:
        returned = {row["shopify_order_id"] for row in conn.execute("""
            SELECT DISTINCT t.shopify_order_id
            FROM gls_tracking.tracking_targets t
            LEFT JOIN gls_tracking.tracking_latest l ON l.target_id=t.id
            WHERE t.shopify_order_id=ANY(%s) AND t.is_active AND t.carrier IN ('GLS','UPS')
              AND (l.returned_at IS NOT NULL OR EXISTS (
                  SELECT FROM gls_tracking.tracking_events e
                  WHERE e.target_id=t.id AND e.status_category IN ('returned','returning')
              ))
        """, ([r["order_id"] for r in flagged],))}
        for row in flagged:
            row["return_signal"] = row["order_id"] in returned
    result["sl"] = coverage(sales)
    if through:
        result["through"] = through.isoformat()
        result["fixed"] = coverage([r for r in sales if r["ordered"] <= through])
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--through", type=date.fromisoformat)
    args = parser.parse_args()
    _load_dotenv_file(str(Path(".env.local").resolve()))
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row, sslmode="require",
                         connect_timeout=10, options="-c default_transaction_read_only=on -c statement_timeout=60000") as db:
        print(json.dumps(inspect_tracking(db, args.through)))
