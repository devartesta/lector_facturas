from lector_facturas.period_lock import frozen_periods
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import pytest


def test_monthly_sales_deadline_uses_madrid_and_includes_entire_first_day():
    from lector_facturas.period_lock import is_sales_period_closed, assert_sales_period_open
    madrid = ZoneInfo("Europe/Madrid")
    assert not is_sales_period_closed("202611", now=datetime(2026, 12, 1, 23, 59, 59, tzinfo=madrid))
    assert is_sales_period_closed("202611", now=datetime(2026, 12, 2, tzinfo=madrid))
    assert is_sales_period_closed("202612", now=datetime(2027, 1, 1, 23, tzinfo=timezone.utc))
    assert not is_sales_period_closed("202606", now=datetime(2026, 7, 1, 21, 59, tzinfo=timezone.utc))
    assert is_sales_period_closed("202606", now=datetime(2026, 7, 1, 22, tzinfo=timezone.utc))
    with pytest.raises(ValueError, match="closed"):
        assert_sales_period_open("202611", now=datetime(2026, 12, 2, tzinfo=madrid))
    with pytest.raises(ValueError):
        is_sales_period_closed("202613")


class _Result:
    def __init__(self, *, one=None, many=None):
        self._one = one
        self._many = many or []

    def fetchone(self):
        return self._one

    def fetchall(self):
        return self._many


class _ExistingStoreConnection:
    def __init__(self):
        self.statements = []

    def execute(self, statement, params=None):
        self.statements.append((statement, params))
        if "to_regclass" in statement:
            return _Result(one={"table_name": "finance.sales_period_freezes"})
        if "SELECT period_yyyymm" in statement:
            return _Result(many=[{"period_yyyymm": "202606"}])
        raise AssertionError(f"Unexpected statement: {statement}")


def test_frozen_periods_does_not_run_ddl_when_store_exists():
    conn = _ExistingStoreConnection()

    assert frozen_periods(conn, company_code="SL", year=2026) == {"202606"}
    assert all("CREATE " not in statement.upper() for statement, _ in conn.statements)
