from io import BytesIO
import pytest
from openpyxl import Workbook
from lector_facturas.pyg_sync import _assert_closed_pyg_sales_unchanged


def test_group_shopify_matches_hub_period_and_entity_rounding():
    from datetime import UTC, datetime
    from lector_facturas.pyg_consolidated_workbook import (
        ConsolidatedPygBundle, _build_main_sheet, _build_quarterly_sheet,
    )
    wb = Workbook()
    bundle = ConsolidatedPygBundle(2026, datetime(2026, 12, 20, tzinfo=UTC))
    _build_main_sheet(wb, bundle)
    _build_quarterly_sheet(wb, bundle)
    main = wb["P&G-CONSOLIDADO"]
    assert main["P6"].value == "=SUM(D6:N6)"
    assert all(main[c].value.startswith("=ROUND(") for c in ("E9", "E11"))
    assert main["O6"].value == "=O7+O9+O11"
    assert wb["P&G-TRIMESTRAL"]["E6"].value == "=SUM('P&G-CONSOLIDADO'!M6:N6)"
    assert ":N" in wb["P&G-TRIMESTRAL"]["E" + str(main.max_row)].value


def publication(amount=10, office=0, sheet="i-shopify-sl"):
    wb = Workbook()
    wb.active.title = sheet
    wb.active.append(["200001", "shopify" if sheet == "i-sl" else "SL", amount])
    expenses = wb.create_sheet("g-expenses-sl")
    expenses.append(["200001", "office", office])
    payload = BytesIO()
    wb.save(payload)
    return payload.getvalue()


@pytest.mark.parametrize("sheet", ["i-shopify-sl", "i-shopify-ltd", "i-shopify-inc", "i-sl"])
def test_expense_publication_preserves_closed_sales(sheet):
    _assert_closed_pyg_sales_unchanged(publication(sheet=sheet), publication(office=173.62, sheet=sheet))
    with pytest.raises(RuntimeError, match="publication refused: 200001"):
        _assert_closed_pyg_sales_unchanged(publication(sheet=sheet), publication(amount=10.01, sheet=sheet))


@pytest.mark.parametrize("sheet", ["i-ltd", "i-inc"])
def test_closed_group_total_is_protected(sheet):
    def content(amount):
        wb = Workbook()
        wb.active.title = sheet
        wb.active.append(["200001", "product_sales", amount])
        buf = BytesIO()
        wb.save(buf)
        return buf.getvalue()
    with pytest.raises(RuntimeError, match="200001"):
        _assert_closed_pyg_sales_unchanged(content(10), content(11))


def test_closed_group_fx_is_protected():
    def content(rate):
        wb = Workbook()
        wb.active.title = "i-sl"
        wb.create_sheet("fx-rates").append(["200001", "GBP", rate])
        buf = BytesIO()
        wb.save(buf)
        return buf.getvalue()
    with pytest.raises(RuntimeError, match="200001"):
        _assert_closed_pyg_sales_unchanged(content(.85), content(.86))


def test_legacy_group_sales_take_reviewed_entity_totals_and_reject_drift():
    from lector_facturas.pyg_consolidated_workbook import _preserve_group_sales
    wb = Workbook()
    wb.active.title = "i-ltd"
    wb.create_sheet("i-inc")
    for tab, country, old in [("i-ltd", "gb", 100), ("i-inc", "us", 120)]:
        for period in ("202610", "209912"):
            wb[tab].append([period, "product_sales", old])
            wb[tab].append([period, "shopify_" + country, old])
    buf = BytesIO()
    wb.save(buf)
    def rows(country, net):
        return [["202610", "product_sales", net], ["202610", "shopify_" + country, net],
                ["202610", "logistics", 5], ["209912", "product_sales", 111],
                ["209912", "shopify_" + country, 111]]
    ltd, inc = rows("gb", 100), rows("us", 120)
    _preserve_group_sales(buf.getvalue(), ltd, inc)
    assert [r[2] for r in ltd] == [100, 100, 5, 111, 111]
    assert [r[2] for r in inc] == [120, 120, 5, 111, 111]
    with pytest.raises(ValueError, match="202610"):
        _preserve_group_sales(buf.getvalue(), rows("gb", 101), inc)
    wb["i-ltd"]["C1"] = 99
    buf = BytesIO()
    wb.save(buf)
    with pytest.raises(ValueError, match="202610"):
        _preserve_group_sales(buf.getvalue(), ltd, inc)


def test_published_sl_history_keeps_original_currency_and_checks_freeze():
    from lector_facturas.pyg_sl_workbook import _published_sl_history
    wb = Workbook()
    wb.active.title = "i-shopify-sl"
    wb.active.append(["200001", "SL", "XX", "XX", 105.06, "PLN", "EUR", .22888533, 24.05, "old"])
    wb.active.append(["200002", "SL", "ES", "ES", 50, "EUR", "EUR", 1, 50, "old"])
    wb.create_sheet("i-shopify-refunds-sl").append(["200001", "SL", "refund"])
    buf = BytesIO()
    wb.save(buf)
    freeze = [dict(order_month_yyyymm="200002",shipping_country_code="ES",amount_net=50)]
    rows, refunds = _published_sl_history(buf.getvalue(), {"200001","200002"}, freeze)
    assert rows[0][5] == "PLN" and rows[0][8] == 24.05
    assert refunds == (("200001", "SL", "refund"),)
    freeze[0]["amount_net"] = 50.01
    with pytest.raises(ValueError, match="200002"):
        _published_sl_history(buf.getvalue(), {"200001","200002"}, freeze)
    with pytest.raises(ValueError, match="200003"):
        _published_sl_history(buf.getvalue(), {"200003"}, [])


def test_pyg_replacement_keeps_id_and_refuses_concurrent_changes():
    from unittest.mock import Mock
    from lector_facturas.pyg_sync import _publish_pyg_revision
    client = Mock()
    before = publication()
    client.list_files.return_value = [{"id": "same"}]
    client.get_file.return_value = {}
    client.download_file_bytes.return_value = before
    after = publication(office=50)
    _publish_pyg_revision(client, "folder", "name", ("same", before), after)
    client.update_workbook.assert_called_once_with(file_id="same", content=after)
    client.download_file_bytes.return_value = publication(office=100)
    with pytest.raises(ValueError, match="Concurrent"):
        _publish_pyg_revision(client, "folder", "name", ("same", before), after)
    assert client.update_workbook.call_count == 1
    client.trash_file.assert_not_called()


def test_annual_sl_keeps_reviewed_inputs_and_rejects_stale_annual_source():
    from lector_facturas.pyg_sl_workbook import _published_sl_history

    def content(amount, source):
        wb = Workbook()
        wb.active.title = "i-shopify-sl"
        wb.active.append(["202610", "SL", "CZ", "CZ", amount, "EUR", "EUR", 1, amount, source])
        buf = BytesIO()
        wb.save(buf)
        return buf.getvalue()

    with pytest.raises(ValueError, match="Obsolete"):
        _published_sl_history(content(10, "finance.ventas_pyg"), {"202610"}, [])
    reviewed = content(30, "ArtestaHub 2026-12-20: SL EUR")
    rows, _ = _published_sl_history(reviewed, {"202610"}, [])
    assert rows[0][4] == rows[0][8] == 30
    with pytest.raises(ValueError, match="monthly close"):
        _published_sl_history(reviewed, {"202610"}, [
            dict(order_month_yyyymm="202610", shipping_country_code="CZ", amount_net=10)])


def test_calendar_cutoff_uses_madrid_and_does_not_hide_previous_year():
    from datetime import UTC, datetime
    from lector_facturas.pyg_daily_sales import last_completed_column
    at = datetime(2026, 12, 31, 23, tzinfo=UTC)
    assert last_completed_column(2026, at) == "O"
    assert last_completed_column(2027, at) == ""
    assert last_completed_column(2026, at.replace(hour=22)) == "N"


def test_missing_or_duplicate_fx_cannot_zero_out_sales():
    from lector_facturas.pyg_consolidated_workbook import _write_fx_rates_sheet, month_keys
    rates = [[p, c, 1] for p in month_keys(2026) for c in ("GBP", "USD")]
    _write_fx_rates_sheet(Workbook(), rates, 2026)
    for bad in [rates[:-1], rates[:-1] + [rates[0]], rates[:-1] + [["202612", "USD", 0]]]:
        with pytest.raises(ValueError, match="rate"):
            _write_fx_rates_sheet(Workbook(), bad, 2026)


def test_pyg_carry_restores_published_month_once_even_after_target_freezes():
    from decimal import Decimal
    from lector_facturas.pyg_sl_workbook import _apply_pyg_timing

    def sale(period, amount):
        return dict(order_month_yyyymm=period, shipping_country_code="NL",
                    payment_currency="EUR", amount_net=Decimal(amount))

    rows = [sale("202611", "42.31"), sale("202612", "-12.69")]
    timing = [sale("202611", "-15.36"), sale("202612", "15.36")]
    expected = [sale("202611", "26.95"), sale("202612", "2.67")]
    assert _apply_pyg_timing(rows, timing) == expected
    assert _apply_pyg_timing(rows[:1], timing) == expected[:1]
    assert _apply_pyg_timing(rows[1:], timing) == expected[1:]
    assert _apply_pyg_timing(rows, timing) == expected
    assert rows[0]["amount_net"] == Decimal("42.31")
    assert sum(r["amount_net"] for r in rows) == sum(r["amount_net"] for r in expected)
