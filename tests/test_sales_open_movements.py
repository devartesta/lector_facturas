from decimal import Decimal

import pytest

from lector_facturas.payment_fees import (
    build_shopify_payout_record, normalize_shopify_balance_transaction,
)
from lector_facturas.sales_normalization import (
    SalesCurrencyNormalizationError, normalize_sl_sales_detail_row,
)


@pytest.mark.parametrize("source", [2, "2", "gid://shopify/OrderTransaction/2", None, "99", "gid://shopify/Order/2"])
def test_charge_does_not_inherit_the_first_charge_month(source):
    payload = dict(type="CHARGE", sourceType="CHARGE", sourceOrderTransactionId=source,
                   associatedOrder={"id": "order"}, transactionDate="2026-03-02T00:00:00Z",
                   amount={"currencyCode": "EUR", "amount": "10"})
    tx = [{"id": "gid://shopify/OrderTransaction/1", "processedAt": "2026-01-30T00:00:00Z"},
          {"id": "gid://shopify/OrderTransaction/2", "processedAt": "2026-02-20T00:00:00Z",
           "amountSet": {"presentmentMoney": {"currencyCode": "SEK", "amount": "110"}}}]
    args = dict(order_map={"order": {"transactions": {"nodes": tx}}}, payout_map={})
    matched = source in (2, "2", tx[1]["id"])
    charge = normalize_shopify_balance_transaction(payload, **args)
    assert charge.transaction_date[:10] == ("2026-02-20" if matched else "2026-03-02")
    payout = build_shopify_payout_record(payload, **args)
    assert payout["presentment_currency"] == ("SEK" if matched else "")
    assert payout["transaction_date"][:10] == ("2026-02-20" if source == tx[1]["id"] else "2026-03-02")
    tx.append(tx[1])
    assert normalize_shopify_balance_transaction(payload, **args).transaction_date.startswith("2026-03")
    del payload["transactionDate"]
    assert normalize_shopify_balance_transaction(payload, **args) is None


def test_foreign_refund_checks_original_pair_and_survives_second_pass():
    pair = {"shop_money": {"amount": "10", "currency_code": "EUR"},
            "presentment_money": {"amount": "110", "currency_code": "SEK"}}
    raw = dict(currency="EUR", presentment_currency="SEK", total_price_set=pair,
               current_total_price_set=pair)
    row = dict(order_month_yyyymm="202612", payment_currency="SEK", shown_gross_presentment=-110,
               shown_tax_presentment=-22, shown_net_presentment=-88, _raw_json=raw)
    converted = normalize_sl_sales_detail_row(row)
    assert converted["shown_gross_presentment"] == Decimal("-10")
    assert normalize_sl_sales_detail_row(dict(converted, _raw_json=raw))["shown_gross_presentment"] == -10
    for change in (dict(payment_currency=""), dict(payment_currency="DKK"),
                   dict(_raw_json=dict(raw, total_price_set=None)),
                   dict(_raw_json=dict(raw, total_tax_set={"shop_money": {"currency_code": "GBP"}})),
                   dict(_sales_order_override=dict(gross_presentment=-9, net_presentment=-7, tax_presentment=-2))):
        with pytest.raises(SalesCurrencyNormalizationError):
            normalize_sl_sales_detail_row({**row, **change})
