from datetime import datetime, timedelta, timezone

from lector_facturas.tracking_health import coverage, cycle_health


def test_failed_orders_are_processed_not_backlog():
    start = datetime(2026, 12, 21, 18, 1, tzinfo=timezone.utc)
    run = dict(id=1431, started_at=start, finished_at=start+timedelta(minutes=49),
               status="completed_with_errors",
               stats=dict(processed=1691, failed=48, eligible_orders=1691, deferred=0))
    result = cycle_health(run, start+timedelta(hours=1))
    assert result["alerts"] == [] and result["failed"] == 48
    assert cycle_health(run, start+timedelta(hours=3, minutes=20))["alerts"] == ["missing_cycle"]
    run.update(status="partial", stats=dict(processed=1690, eligible_orders=1691, deferred=1))
    assert cycle_health(run, start+timedelta(hours=1))["alerts"] == ["backlog"]
    run["stats"]["processed"] = 10
    assert "inconsistent_counts" in cycle_health(run, start+timedelta(hours=1))["alerts"]


def test_running_is_not_finished_or_deferred():
    start = datetime(2026, 12, 21, 21, 1, tzinfo=timezone.utc)
    run = dict(id=1, started_at=start, finished_at=None, status="running", stats={})
    assert cycle_health(run, start+timedelta(minutes=100))["alerts"] == []
    assert cycle_health(run, start+timedelta(minutes=136))["alerts"] == ["overdue"]


def test_cohort_changes_only_when_membership_changes():
    rows = [dict(order_name=name, delivered_on=None, customer_status=status, has_error=False, return_signal=False)
            for name, status in (("A", "picked_up"), ("B", "in_transit"))]
    original = coverage(rows)
    assert original["delivered_without_date"] == 1 and original["undated"] == 2
    assert original["review_without_return"] == 1
    rows[0]["return_signal"] = True
    assert coverage(rows)["review_without_return"] == 0
    assert coverage(rows)["with_return_signal"] == 1
    rows[0]["delivered_on"] = "2026-12-20"
    current = coverage(rows[::-1])
    assert current["dated"] == 1 and current["delivered_without_date"] == 0
    assert current["cohort"] == original["cohort"]
    rows[1]["order_name"] = "C"
    assert coverage(rows)["cohort"] != original["cohort"]
