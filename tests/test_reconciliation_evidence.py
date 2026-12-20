from decimal import Decimal

import pytest

from lector_facturas import payment_reconciliation as recon


def test_recoveries_are_not_automatically_wins():
    assert recon._dispute_status(-6490, 5, 120) == "Partial recovery"
    assert recon._dispute_status(-6490, 6490, 30) == recon.CB_WON
    assert recon._dispute_status(0, 6490, None) == "Review"
    assert recon._dispute_status(-6490, 0, 10) == recon.CB_OPEN


def test_gift_card_uses_successful_movements_in_madrid_not_order_value():
    def tx(key, kind="SALE", status="SUCCESS", date="2026-11-30T23:30:00Z"):
        return dict(id=key, gateway="gift_card", kind=kind, status=status, processedAt=date,
                    amountSet=dict(shopMoney=dict(amount="100", currencyCode="EUR"),
                                   presentmentMoney=dict(amount="446.59", currencyCode="PLN")))
    nodes = [tx("a"), tx("b", "REFUND"), tx("c"), tx("d", status="FAILURE"),
             tx("e", date="2026-12-31T23:00:00Z"), dict(tx("f"), gateway="paypal")]
    assert recon._card_net(nodes, "202612", "EUR") == Decimal("100")
    assert recon._card_net(nodes, "202612", "GBP") is None
    assert recon._card_net([tx("a"), tx("b","REFUND")], "202612", "EUR") == 0
    assert recon._card_net([], "202612", "EUR") is None
    assert recon._card_net([tx("a"),tx("a")], "202612", "EUR") is None


@pytest.mark.parametrize("paid,expected", [("30","50"), ("80","0"), (None,"80")])
def test_only_confirmed_card_portion_moves_off_cash_gateway(paid,expected):
    row = dict(importe_contab=Decimal("80"))
    allocated = recon._split_card(row, Decimal(paid) if paid else None)
    assert row["importe_contab"] == Decimal(expected)
    assert allocated + row["importe_contab"] == Decimal("80")
    assert recon._split_card(dict(importe_contab=Decimal("20")), Decimal("50")) == 0


def test_movement_sheet_does_not_turn_card_issues_or_holds_into_sales():
    from io import BytesIO
    from datetime import date
    from openpyxl import load_workbook
    from lector_facturas.payment_reconciliation_workbook import build_reconciliation_workbook
    report = recon.ReconciliationReport("202612", "SL", card_movements=[
        dict(name="A", kind="Issue", amount=100, allocated=None),
        dict(name="B", kind="Issue pending", amount=75, allocated=None)],
        dispute_movements=[dict(order_name="C", channel="PayPal", event="T1111", day=date(2026,12,1),
                                currency="EUR", amount=50, principal=0, fee_cost=0, state="D")])
    wb = load_workbook(BytesIO(build_reconciliation_workbook(report)), read_only=True)
    assert wb["Summary"]["E7"].value is None
    rows = list(wb["Payment movements"].values)
    assert rows[1][-1] == "Stored balance"
    assert rows[2][-1] == "Review"
    assert rows[3][5:8] == (50, 0, 0)
    wb.close()
