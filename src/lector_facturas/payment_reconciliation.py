"""Reconcile accounting sales vs payment channel charges (Shopify Payments + PayPal).

Sources
-------
Accounting : finance.informe_vat_gestorias_detalle
             One row per order per period; shown_gross_presentment <> 0 covers both
             sales and refund lines.

Payment    : invoices.shopify_payout_transactions   (Shopify Payments)
             invoices.paypal_transactions_raw        (PayPal)

The join key is order_name (e.g. "AS-12345", "UK-29364").

Three output buckets per channel (Shopify / PayPal):
  only_accounting  – in accounting, no matching charge in payment channel
  only_payment     – charge in payment channel, no matching accounting entry for the period
  amount_diff      – in both, |accounting - payment| > 0.01

Chargeback lifecycle
--------------------
Shopify:
  dispute_withdrawal → money deducted from payout (dispute opened)
  dispute_reversal   → money returned (can be partial)
  No reversal        → dispute still open or lost

PayPal:
  T1110 → dispute hold/claim debit (stored as a negative movement)
  T1111 → release of a hold, not a second debit or a confirmed win
  T1106 → payment reversal; T1112 cancels a transfer, not a dispute
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

if TYPE_CHECKING:
    from lector_facturas.payment_fees import ShopifyPaymentsConfig

try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]
    dict_row = None  # type: ignore[assignment]


SHOPIFY_ADMIN_BASE = "https://admin.shopify.com/store/artesta/orders"

# Maps company_code → accounting currency filter
COMPANY_CURRENCY: dict[str, str] = {
    "SL": "EUR",
    "LTD": "GBP",
    "INC": "USD",
}

# Chargeback status labels
CB_OPEN = "In dispute"      # withdrawal/hold present, no reversal yet
CB_WON  = "Won"             # reversal received — dispute resolved in our favour
CB_LOST = "Likely lost"     # no reversal after CB_LOST_DAYS — assumed lost

# Disputes older than this many days without reversal are flagged as CB_LOST
CB_LOST_DAYS = 75


def _dispute_status(withdrawal, recovery, days):
    if not withdrawal or withdrawal > 0 or recovery < 0 or recovery > -withdrawal:
        return "Review"
    if recovery:
        return CB_WON if withdrawal + recovery == 0 else "Partial recovery"
    return CB_LOST if days is not None and days >= CB_LOST_DAYS else CB_OPEN


def _card_net(nodes: list[dict], period: str, currency: str) -> Decimal | None:
    """Signed successful gift-card principal, not the order or the payout total."""
    seen = set()
    total = Decimal(0)
    for tx in nodes:
        if tx.get("gateway") != "gift_card" or tx.get("status") != "SUCCESS":
            continue
        if tx.get("kind") not in {"SALE", "CAPTURE", "REFUND"}:
            continue
        if not tx.get("processedAt") or not tx.get("id") or tx["id"] in seen:
            return None
        day = datetime.fromisoformat(tx["processedAt"].replace("Z", "+00:00"))
        if not day.tzinfo or day.astimezone(ZoneInfo("Europe/Madrid")).strftime("%Y%m") != period:
            continue
        seen.add(tx["id"])
        pair = tx.get("amountSet") or {}
        money = next((pair[key] for key in ("shopMoney", "presentmentMoney")
                      if (pair.get(key) or {}).get("currencyCode") == currency), None)
        if not money or money.get("amount") is None:
            return None
        amount = abs(Decimal(str(money["amount"])))
        total += -amount if tx["kind"] == "REFUND" else amount
    return total if seen else None


def _split_card(row: dict, paid: Decimal | None) -> Decimal:
    gross = row["importe_contab"]
    if paid is None or gross * paid < 0 or abs(paid) > abs(gross):
        return Decimal(0)
    row["importe_contab"] -= paid
    return paid


def _period_detail_table(period_yyyymm: str) -> str:
    if len(period_yyyymm) != 6 or not period_yyyymm.isdigit():
        raise ValueError(f"Invalid period_yyyymm: {period_yyyymm!r}")
    return f"finance.informe_vat_gestorias_detalle_{period_yyyymm}"


def _period_sales_table(period_yyyymm: str) -> str:
    if len(period_yyyymm) != 6 or not period_yyyymm.isdigit():
        raise ValueError(f"Invalid period_yyyymm: {period_yyyymm!r}")
    return f"shopify.ventas_{period_yyyymm}"


def _preferred_current_detail_rows_cte(period_yyyymm: str) -> str:
    """Current-period accounting rows for reconciliation.

    The monthly partition (finance.informe_vat_gestorias_detalle_YYYYMM) is the
    only source that consistently carries company-currency-normalized rows for
    non-EUR/GBP/USD checkout currencies (for example SEK or CZK orders booked
    into SL in EUR). However, after sales-normalization fixes the rolling base
    table is often refreshed before the month partition. To keep the
    reconciliation self-healing on Railway, we prefer base-table rows when they
    are already stored in the company currency and fall back to the partition
    for the remaining orders.
    """
    detalle_table = _period_detail_table(period_yyyymm)
    return f"""
        preferred_detail_rows AS (
            SELECT
                b.order_month_yyyymm,
                b.order_date,
                b.order_name,
                b.shipping_country_code,
                b.shipping_state_code,
                b.payment_gateway_names,
                b.is_rever_tag,
                b.is_hannun_tag,
                b.is_mirakl_tag,
                b.standard_rate,
                b.payment_currency,
                b.tax_rate,
                b.shown_tax_presentment,
                b.shown_gross_presentment,
                b.shown_net_presentment,
                b.tags,
                b.descuadre
            FROM finance.informe_vat_gestorias_detalle b
            WHERE b.order_month_yyyymm = %s
              AND b.payment_currency = %s

            UNION ALL

            SELECT
                p.order_month_yyyymm,
                p.order_date,
                p.order_name,
                p.shipping_country_code,
                p.shipping_state_code,
                p.payment_gateway_names,
                p.is_rever_tag,
                p.is_hannun_tag,
                p.is_mirakl_tag,
                p.standard_rate,
                p.payment_currency,
                p.tax_rate,
                p.shown_tax_presentment,
                p.shown_gross_presentment,
                p.shown_net_presentment,
                p.tags,
                p.descuadre
            FROM {detalle_table} p
            WHERE p.payment_currency = %s
              AND NOT EXISTS (
                    SELECT 1
                    FROM finance.informe_vat_gestorias_detalle b
                    WHERE b.order_month_yyyymm = %s
                      AND b.payment_currency = %s
                      AND b.order_name = p.order_name
              )
        )
    """


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class ReconciliationRow:
    order_name: str
    order_date: str | None              # "DD/MM/YYYY" as stored in DB
    shipping_country_code: str | None
    currency: str | None
    accounting_amount: Decimal | None   # shown_gross_presentment
    payment_amount: Decimal | None      # SUM of all movements from payment channel
    diff: Decimal | None                # payment_amount - accounting_amount (None if one side missing)
    shopify_url: str | None
    is_gift_card: bool
    is_chargeback: bool
    chargeback_status: str | None       # CB_OPEN / CB_WON / None


@dataclass
class ChannelReconciliation:
    only_accounting: list[ReconciliationRow] = field(default_factory=list)
    only_payment: list[ReconciliationRow] = field(default_factory=list)
    amount_diff: list[ReconciliationRow] = field(default_factory=list)


@dataclass
class B2BOrderRow:
    """One manual-payment (gateway='manual') order for the period."""
    order_name: str
    order_date: str | None
    shipping_country_code: str | None
    category: str | None               # tags field
    vat_pct: Decimal
    base: Decimal
    vat: Decimal
    total: Decimal
    shopify_url: str | None


@dataclass
class ChargebackInventoryRow:
    """One row per order that has had a chargeback in the last 12 months."""
    channel: str                        # "Shopify" or "PayPal"
    order_name: str
    order_date: str | None              # original order date (from accounting)
    shipping_country_code: str | None
    currency: str | None
    accounting_amount: Decimal | None   # net sales amount booked in accounting
    withdrawal_date: str | None         # date dispute was opened / hold applied
    withdrawal_amount: Decimal | None   # amount retained (always negative — outflow)
    reversal_date: str | None           # date dispute was resolved (None if still open)
    reversal_amount: Decimal | None     # amount returned (positive, None if still open)
    net_impact: Decimal | None          # withdrawal + reversal (0 if won, negative if open/lost)
    days_open: int | None               # days since withdrawal (or until reversal if won)
    status: str                         # CB_OPEN, CB_WON, or CB_LOST
    shopify_url: str | None


@dataclass
class GiftCardRow:
    """One gift card issued by the store (sold as a product)."""
    gift_card_id: int
    code_last4: str             # last 4 characters of the gift card code
    currency: str
    initial_value: Decimal
    balance: Decimal
    amount_used: Decimal        # initial_value - balance
    pct_used: Decimal           # fraction 0–1
    created_at: str             # "DD/MM/YYYY"
    expires_on: str | None      # "DD/MM/YYYY" or None
    order_name: str | None      # e.g. "AS-12345" (order that sold the gift card)
    shopify_url: str | None     # link to the originating order


@dataclass
class ReconciliationReport:
    period_yyyymm: str
    company_code: str
    shopify: ChannelReconciliation = field(default_factory=ChannelReconciliation)
    paypal: ChannelReconciliation = field(default_factory=ChannelReconciliation)
    chargeback_inventory: list[ChargebackInventoryRow] = field(default_factory=list)
    b2b_orders: list[B2BOrderRow] = field(default_factory=list)
    gift_card_inventory: list[GiftCardRow] = field(default_factory=list)
    # Grand totals for the summary sheet (all orders, including matching ones)
    shopify_accounting_total: Decimal = field(default_factory=lambda: Decimal("0"))
    shopify_payment_total:    Decimal = field(default_factory=lambda: Decimal("0"))
    paypal_accounting_total:  Decimal = field(default_factory=lambda: Decimal("0"))
    paypal_payment_total:     Decimal = field(default_factory=lambda: Decimal("0"))
    gift_card_accounting_total: Decimal = field(default_factory=lambda: Decimal("0"))
    gift_card_payment_total:    Decimal = field(default_factory=lambda: Decimal("0"))
    exchange_operations: list[dict] = field(default_factory=list)
    card_movements: list[dict] = field(default_factory=list)
    dispute_movements: list[dict] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _extract_numeric_order_id(gid: str | None) -> str | None:
    """'gid://shopify/Order/6903815733586' → '6903815733586'"""
    if not gid:
        return None
    parts = gid.rsplit("/", 1)
    if len(parts) == 2 and parts[1].isdigit():
        return parts[1]
    return None


def _shopify_url(pedido_id: str | None, order_id_gid: str | None) -> str | None:
    numeric = pedido_id or _extract_numeric_order_id(order_id_gid)
    if numeric:
        return f"{SHOPIFY_ADMIN_BASE}/{numeric}"
    return None


def _parse_gateways(raw: str | None) -> list[str]:
    try:
        return json.loads(raw) if raw else []
    except Exception:
        return []


def _dec(val: object) -> Decimal | None:
    if val is None:
        return None
    return Decimal(str(val))


def _qdec(val: object) -> Decimal | None:
    d = _dec(val)
    return d.quantize(Decimal("0.01")) if d is not None else None


# ---------------------------------------------------------------------------
# Gift card helpers (Shopify REST API)
# ---------------------------------------------------------------------------

def _shopify_access_token(config: "ShopifyPaymentsConfig") -> str:
    """Obtain a short-lived OAuth access token for the Shopify Admin API."""
    body = urlencode({
        "grant_type": "client_credentials",
        "client_id": config.client_id,
        "client_secret": config.client_secret,
    }).encode("utf-8")
    req = Request(
        f"https://{config.normalized_shop_name}.myshopify.com/admin/oauth/access_token",
        data=body,
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        with urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Shopify token request failed: {exc.code} {detail}") from exc
    return str(payload["access_token"])


def _next_page_url(link_header: str) -> str | None:
    """Parse a Shopify 'Link' response header and return the rel="next" URL."""
    for part in link_header.split(","):
        part = part.strip()
        if 'rel="next"' in part:
            url_part = part.split(";")[0].strip()
            if url_part.startswith("<") and url_part.endswith(">"):
                return url_part[1:-1]
    return None


def _shopify_rest_get(url: str, token: str) -> tuple[Any, str]:
    """Make a GET request to the Shopify Admin REST API.

    Returns (response_body_as_dict, link_header_str).
    """
    req = Request(
        url,
        headers={
            "X-Shopify-Access-Token": token,
            "Content-Type": "application/json",
        },
    )
    try:
        with urlopen(req, timeout=60) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            link_header = resp.headers.get("Link", "")
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Shopify REST request failed [{exc.code}]: {detail}") from exc
    return body, link_header


def fetch_gift_cards(
    config: "ShopifyPaymentsConfig",
    *,
    conn: Any,
    lookback_months: int = 12,
) -> list[GiftCardRow]:
    """Fetch all gift cards created in the last *lookback_months* months.

    Calls the Shopify Admin REST API (/admin/api/{version}/gift_cards.json)
    for both enabled and disabled cards, handles cursor-based pagination,
    then enriches each card with the originating order_name via a DB lookup.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(days=30 * lookback_months)
    created_at_min = cutoff.strftime("%Y-%m-%dT%H:%M:%SZ")

    token = _shopify_access_token(config)
    base_url = (
        f"https://{config.normalized_shop_name}.myshopify.com"
        f"/admin/api/{config.api_version}/gift_cards.json"
    )

    all_cards: list[dict] = []
    seen_ids: set[int] = set()

    for status in ("enabled", "disabled"):
        url: str | None = (
            f"{base_url}?status={status}&created_at_min={created_at_min}&limit=250"
        )
        while url:
            payload, link_header = _shopify_rest_get(url, token)
            for card in payload.get("gift_cards", []):
                cid = int(card.get("id", 0))
                if cid and cid not in seen_ids:
                    seen_ids.add(cid)
                    all_cards.append(card)
            url = _next_page_url(link_header)

    # Build order_name lookup: numeric Shopify order_id → pedido_id (order_name)
    raw_order_ids = [str(int(c["order_id"])) for c in all_cards if c.get("order_id")]
    order_name_map: dict[str, str] = {}
    if raw_order_ids:
        try:
            rows = conn.execute(
                """
                SELECT order_id::text AS numeric_id, pedido_id
                FROM shopify.orders
                WHERE order_id::text = ANY(%s)
                """,
                (raw_order_ids,),
            ).fetchall()
            for r in rows:
                order_name_map[str(r["numeric_id"])] = str(r["pedido_id"])
        except Exception:  # noqa: BLE001
            pass  # order names are optional; URLs still work without them

    # Sort newest first
    all_cards.sort(key=lambda c: c.get("created_at", ""), reverse=True)

    result: list[GiftCardRow] = []
    for card in all_cards:
        iv  = Decimal(str(card.get("initial_value") or "0")).quantize(Decimal("0.01"))
        bal = Decimal(str(card.get("balance")       or "0")).quantize(Decimal("0.01"))
        used = (iv - bal).quantize(Decimal("0.01"))
        pct  = (used / iv).quantize(Decimal("0.0001")) if iv != Decimal("0") else Decimal("0")

        created_raw = card.get("created_at", "")
        created_str = ""
        if created_raw:
            try:
                dt = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
                created_str = dt.strftime("%d/%m/%Y")
            except ValueError:
                created_str = created_raw[:10]

        expires_raw = card.get("expires_on")  # "YYYY-MM-DD" or None
        expires_str: str | None = None
        if expires_raw:
            try:
                expires_str = datetime.strptime(expires_raw, "%Y-%m-%d").strftime("%d/%m/%Y")
            except ValueError:
                expires_str = expires_raw

        order_id_raw = card.get("order_id")
        order_id_str = str(int(order_id_raw)) if order_id_raw else None
        order_name   = order_name_map.get(order_id_str) if order_id_str else None
        shopify_url  = (
            f"{SHOPIFY_ADMIN_BASE}/{order_id_str}" if order_id_str else None
        )

        result.append(GiftCardRow(
            gift_card_id=int(card["id"]),
            code_last4=str(card.get("last_characters", "")),
            currency=str(card.get("currency", "")),
            initial_value=iv,
            balance=bal,
            amount_used=used,
            pct_used=pct,
            created_at=created_str,
            expires_on=expires_str,
            order_name=order_name,
            shopify_url=shopify_url,
        ))

    return result


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def build_reconciliation(
    *,
    database_url: str,
    company_code: str,
    period_yyyymm: str,
    shopify_config: "ShopifyPaymentsConfig | None" = None,
    gift_card_lookback_months: int = 12,
) -> ReconciliationReport:
    """Query DB and return a ReconciliationReport for company_code / period_yyyymm.

    If *shopify_config* is provided, the gift card inventory (last
    *gift_card_lookback_months* months) is fetched from the Shopify Admin API
    and included in the report. Without it, gift_card_inventory is empty.
    """
    if psycopg is None:
        raise RuntimeError("psycopg is not installed.")

    currency = COMPANY_CURRENCY.get(company_code)
    if not currency:
        raise ValueError(
            f"Unknown company_code '{company_code}'. Expected one of: {list(COMPANY_CURRENCY)}"
        )
    ventas_table = _period_sales_table(period_yyyymm)
    preferred_detail_cte = _preferred_current_detail_rows_cte(period_yyyymm)
    if company_code == "INC":
        from lector_facturas.inc_sales_accounting import inc_sales_detail_sql

        preferred_detail_cte = (
            "request AS (SELECT %s::text,%s::text,%s::text,%s::text,%s::text), "
            f"preferred_detail_rows AS ({inc_sales_detail_sql(period_yyyymm)})"
        )

    from lector_facturas.inc_sales_accounting import exchange_families, group_exchange_entries
    from lector_facturas.sales_month_close import accounting_history_sql, preserve_closed_sales_period

    preserve_closed_sales_period(database_url=database_url, company=company_code, period=period_yyyymm)

    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        if conn.execute(
            "SELECT 1 FROM finance.sales_period_freezes WHERE company_code=%s AND period_yyyymm=%s",
            (company_code, period_yyyymm),
        ).fetchone():
            # Same five bindings as the open-period CTE. No live dates or amounts.
            preferred_detail_cte = f"""
                request AS (SELECT %s::text AS period, %s::text, %s::text, %s::text, %s::text),
                preferred_detail_rows AS (
                    SELECT * FROM ({accounting_history_sql(company_code, snapshots_only=True)}) h
                    WHERE order_month_yyyymm=(SELECT period FROM request)
                )"""
            ventas_table = "preferred_detail_rows"
        exchange_groups = exchange_families(conn.execute(
            "SELECT raw_json->>'name' AS order_name, raw_json->>'note' AS note "
            "FROM shopify.json_orders WHERE raw_json->>'note' ILIKE '%exchange%'"
        ).fetchall())
        # -- Accounting: one row per order_name.
        # Includes both sales (positive) and refund lines (negative) so the net
        # per order matches what the payment channel should have settled.
        acct_rows = conn.execute(
            f"""
            WITH {preferred_detail_cte}
            SELECT
                d.order_name,
                COALESCE(v.order_date, d.order_date)                          AS order_date,
                d.shipping_country_code,
                d.payment_currency                                           AS currency,
                SUM(d.shown_gross_presentment)                              AS importe_contab,
                bool_or(d.payment_gateway_names @> '["gift_card"]'::jsonb)  AS gift_card,
                d.payment_gateway_names::text                               AS gateways_raw
            FROM preferred_detail_rows d
            LEFT JOIN {ventas_table} v
              ON d.order_name = v.order_name
             AND d.payment_currency = v.payment_currency
            WHERE d.shown_gross_presentment <> 0
              AND (d.payment_gateway_names @> '["shopify_payments"]'::jsonb
                   OR d.payment_gateway_names @> '["paypal"]'::jsonb)
            GROUP BY d.order_name, COALESCE(v.order_date, d.order_date), d.shipping_country_code,
                     d.payment_currency, d.payment_gateway_names
            """,
            (period_yyyymm, currency, currency, period_yyyymm, currency),
        ).fetchall()

        # -- Payment: Shopify Payments.
        # Uses shopify_payout_transactions filtered by transaction_date in Madrid
        # timezone — this aligns with order_month_yyyymm in accounting.
        #
        # Disputes and fees reconcile separately from sales and refunds.
        shopify_pay_rows = conn.execute(
            """
            SELECT
                order_name,
                MAX(order_id)                          AS order_id,
                SUM(amount)                            AS importe_pago,
                false AS tiene_chargeback, NULL::text AS chargeback_status
            FROM invoices.shopify_payout_transactions
            WHERE company_code  = %s
              AND to_char(transaction_date AT TIME ZONE 'Europe/Madrid', 'YYYYMM') = %s
              AND type IN ('charge', 'refund', 'shop_cash_credit', 'shop_cash_debit')
              AND order_name IS NOT NULL AND order_name <> ''
            GROUP BY order_name
            """,
            (company_code, period_yyyymm),
        ).fetchall()

        # PayPal sales and refunds only. Never count an outgoing purchase as a sale.
        paypal_pay_rows = conn.execute(
            """
            SELECT
                COALESCE(NULLIF(t.shopify_order_name, ''), parent.shopify_order_name)
                                        AS order_name,
                NULL::text              AS order_id,
                SUM(
                            CASE
                                WHEN COALESCE(NULLIF(t.divisa, ''), '') = %s THEN t.bruto
                                WHEN COALESCE(
                                         (j.raw_json -> 'subtotal_price_set' -> 'presentment_money' ->> 'amount')::numeric,
                                         0
                                     )
                                   + COALESCE(
                                         (j.raw_json -> 'total_shipping_price_set' -> 'presentment_money' ->> 'amount')::numeric,
                                         0
                                     ) <> 0
                                THEN ROUND(
                                    t.bruto
                                    * (
                                        COALESCE(
                                            (j.raw_json -> 'subtotal_price_set' -> 'shop_money' ->> 'amount')::numeric,
                                            0
                                        )
                                        + COALESCE(
                                            (j.raw_json -> 'total_shipping_price_set' -> 'shop_money' ->> 'amount')::numeric,
                                            0
                                        )
                                    )
                                    / NULLIF(
                                        COALESCE(
                                            (j.raw_json -> 'subtotal_price_set' -> 'presentment_money' ->> 'amount')::numeric,
                                            0
                                        )
                                        + COALESCE(
                                            (j.raw_json -> 'total_shipping_price_set' -> 'presentment_money' ->> 'amount')::numeric,
                                            0
                                        ),
                                        0
                                    ),
                                    2
                                )
                                ELSE t.bruto
                            END
                ) AS importe_pago,
                false AS tiene_chargeback, NULL::text AS chargeback_status
            FROM invoices.paypal_transactions_raw t
            LEFT JOIN invoices.paypal_transactions_raw parent
                ON parent.transaction_id    = t.reference_transaction_id
               AND parent.shopify_order_name IS NOT NULL
               AND parent.shopify_order_name <> ''
            LEFT JOIN shopify.json_orders j
                ON j.raw_json ->> 'name' = COALESCE(NULLIF(t.shopify_order_name, ''), parent.shopify_order_name)
            WHERE t.company_code = %s
              AND ((t.tipo='T0006' AND t.bruto>0) OR (t.tipo='T1107' AND t.bruto<0))
              AND to_char(
                    t.transaction_date AT TIME ZONE 'Europe/Madrid',
                    'YYYYMM'
                  ) = %s
              AND (
                   (t.shopify_order_name IS NOT NULL AND t.shopify_order_name <> '')
                OR (parent.shopify_order_name IS NOT NULL AND parent.shopify_order_name <> '')
              )
            GROUP BY COALESCE(NULLIF(t.shopify_order_name, ''), parent.shopify_order_name)
            """,
            (currency, company_code, period_yyyymm),
        ).fetchall()

        # -- pedido_id for Shopify links (accounting-only orders have no GID) --
        pedido_rows = conn.execute(
            """
            SELECT order_name, pedido_id::text AS pedido_id
            FROM finance.order_sales
            WHERE payment_currency = %s
              AND order_name IS NOT NULL AND order_name <> ''
            """,
            (currency,),
        ).fetchall()

        # -- B2B / manual payment orders for the period (gateway='manual', [] or [""],
        #    excluding Hannun and Rever, non-zero gross) --
        b2b_rows = conn.execute(
            f"""
            WITH {preferred_detail_cte}
            SELECT
                d.order_name,
                COALESCE(v.order_date, d.order_date) AS order_date,
                d.shipping_country_code,
                d.tags,
                d.tax_rate,
                SUM(d.shown_tax_presentment)   AS iva,
                SUM(d.shown_net_presentment)   AS base,
                SUM(d.shown_gross_presentment) AS total
            FROM preferred_detail_rows d
            LEFT JOIN {ventas_table} v
              ON d.order_name = v.order_name
             AND d.payment_currency = v.payment_currency
            WHERE d.shown_gross_presentment <> 0
              AND d.is_hannun_tag = 0
              AND d.is_rever_tag  = 0
              AND (
                  d.payment_gateway_names @> '[\"manual\"]'::jsonb
               OR d.payment_gateway_names = '[]'::jsonb
               OR d.payment_gateway_names @> '[\"\"]'::jsonb
              )
            GROUP BY d.order_name, COALESCE(v.order_date, d.order_date), d.shipping_country_code, d.tags, d.tax_rate
            ORDER BY d.order_name
            """,
            (period_yyyymm, currency, currency, period_yyyymm, currency),
        ).fetchall()

        # -- Shopify numeric order_id for B2B orders (for building hyperlinks) --
        # finance.order_sales does not always have entries for manual orders,
        # so we query shopify.orders directly.
        b2b_order_names = [r["order_name"] for r in b2b_rows if r["order_name"]]
        if b2b_order_names:
            b2b_shopify_id_rows = conn.execute(
                """
                SELECT pedido_id, order_id::text AS shopify_numeric_id
                FROM shopify.orders
                WHERE pedido_id = ANY(%s)
                """,
                (b2b_order_names,),
            ).fetchall()
        else:
            b2b_shopify_id_rows = []

        # -- Gift card orders (product is a gift card, not paid with gift card) --
        gift_card_rows = conn.execute(
            """
            SELECT DISTINCT pedido_id AS order_name
            FROM shopify.order_items
            WHERE gift_card = true
              AND pedido_id IS NOT NULL AND pedido_id <> ''
            """,
        ).fetchall()

        # -- Gift-card-only orders for the period.
        # These orders are valid sales that appear in gestoría, but they do not
        # settle via Shopify Payments / PayPal / manual transfer. We surface them
        # as a dedicated summary channel so the reconciliation grand total matches
        # the sales workbook without misclassifying them as bank transfers.
        gift_card_only_rows = conn.execute(
            f"""
            WITH {preferred_detail_cte}
            SELECT
                d.order_name,
                SUM(d.shown_gross_presentment) AS total
            FROM preferred_detail_rows d
            WHERE d.shown_gross_presentment <> 0
              AND COALESCE(d.is_hannun_tag, 0) = 0
              AND d.payment_gateway_names @> '["gift_card"]'::jsonb
              AND NOT (
                    d.payment_gateway_names @> '["shopify_payments"]'::jsonb
                 OR d.payment_gateway_names @> '["paypal"]'::jsonb
                 OR d.payment_gateway_names @> '["manual"]'::jsonb
                 OR d.payment_gateway_names = '[]'::jsonb
                 OR d.payment_gateway_names @> '[""]'::jsonb
              )
            GROUP BY d.order_name
            """,
            (period_yyyymm, currency, currency, period_yyyymm, currency),
        ).fetchall()

        issued = conn.execute("""
            SELECT raw_json->>'name' AS name,
                   to_char((raw_json->>'created_at')::timestamptz AT TIME ZONE 'Europe/Madrid','YYYYMM') AS period,
                   (raw_json#>>'{total_price_set,shop_money,amount}')::numeric AS gross
            FROM shopify.json_orders
            WHERE raw_json->>'name'=ANY(%s) AND raw_json->>'financial_status'='paid'
              AND coalesce(raw_json->>'test','false')='false'
              AND raw_json->>'cancelled_at' IS NULL
              AND raw_json#>>'{total_price_set,shop_money,currency_code}'=%s
              AND jsonb_array_length(raw_json->'line_items') > 0
              AND NOT EXISTS (SELECT FROM jsonb_array_elements(raw_json->'line_items') item
                              WHERE item->>'gift_card' IS DISTINCT FROM 'true')
        """, ([r["order_name"] for r in gift_card_rows], currency)).fetchall()
        names = {r["order_name"] for r in acct_rows if r["gift_card"]}
        names.update(r["order_name"] for r in gift_card_only_rows)
        cards = {}
        if names and shopify_config is not None:
            from lector_facturas.payment_fees import ShopifyPaymentsClient
            gids = conn.execute("""
                SELECT 'gid://shopify/Order/' || order_id AS gid
                FROM shopify.json_orders WHERE raw_json->>'name'=ANY(%s)
            """, (list(names),)).fetchall()
            orders = ShopifyPaymentsClient(shopify_config)._fetch_order_details([r["gid"] for r in gids])
            cards = {o["name"]: _card_net(o["transactions"], period_yyyymm, currency)
                     for o in orders.values() if o["name"] in names}

        # Reconcile principal and fees independently. T1111 cancels a hold;
        # it is not evidence that the underlying dispute was won.
        disputes = conn.execute("""
            WITH movements AS (
                SELECT 'Shopify' AS channel, order_name, order_id::text, currency,
                       transaction_date, type AS event, amount, fee, NULL::text AS state
                FROM invoices.shopify_payout_transactions
                WHERE company_code=%s AND type IN ('dispute_withdrawal','dispute_reversal','chargeback_fee')
                UNION ALL
                SELECT 'PayPal', coalesce(nullif(t.shopify_order_name,''),parent.shopify_order_name),
                       NULL, t.divisa, t.transaction_date, t.tipo, t.bruto, -t.tarifa,
                       t.raw_payload#>>'{transaction_info,transaction_status}'
                FROM invoices.paypal_transactions_raw t
                LEFT JOIN invoices.paypal_transactions_raw parent
                  ON parent.transaction_id=t.reference_transaction_id AND parent.company_code=t.company_code
                WHERE t.company_code=%s AND t.tipo IN ('T1106','T1110','T1111','T0114')
            )
            SELECT *, (transaction_date AT TIME ZONE 'Europe/Madrid')::date AS day
            FROM movements
            WHERE transaction_date >= (to_date(%s,'YYYYMM') - interval '11 months') AT TIME ZONE 'Europe/Madrid'
              AND transaction_date < (to_date(%s,'YYYYMM') + interval '1 month') AT TIME ZONE 'Europe/Madrid'
            ORDER BY transaction_date
        """, (company_code, company_code, period_yyyymm, period_yyyymm)).fetchall()
        # Accounting data for chargeback orders (to get order_date, country, amount)
        cb_order_names = sorted({r["order_name"] for r in disputes if r["order_name"]})
        if cb_order_names:
            cb_acct_rows = conn.execute(
                f"""
                WITH {preferred_detail_cte},
                accounting_rows AS (
                    SELECT
                        d.order_name,
                        COALESCE(v.order_date, d.order_date) AS order_date,
                        d.shipping_country_code,
                        d.payment_currency,
                        d.shown_gross_presentment
                    FROM preferred_detail_rows d
                    LEFT JOIN {ventas_table} v
                      ON d.order_name = v.order_name
                     AND d.payment_currency = v.payment_currency
                    WHERE d.order_name = ANY(%s)
                    UNION ALL
                    SELECT
                        m.order_name,
                        m.order_date,
                        m.shipping_country_code,
                        m.payment_currency,
                        m.shown_gross_presentment
                    FROM ({accounting_history_sql(company_code)}) m
                    WHERE m.order_month_yyyymm <> %s
                      AND m.order_name = ANY(%s)
                      AND m.payment_currency = %s
                )
                SELECT
                    order_name,
                    MIN(order_date) AS order_date,
                    shipping_country_code,
                    payment_currency AS currency,
                    SUM(shown_gross_presentment) AS importe_contab
                FROM accounting_rows
                GROUP BY order_name, shipping_country_code, payment_currency
                """,
                (period_yyyymm, currency, currency, period_yyyymm, currency, cb_order_names, period_yyyymm, cb_order_names, currency),
            ).fetchall()
        else:
            cb_acct_rows = []

        # Gift cards: Shopify Admin REST API + DB order_name enrichment.
        # This is done inside the open connection so fetch_gift_cards can
        # join against shopify.orders without re-opening a second connection.
        _gc_from_api: list[GiftCardRow] = []
        if shopify_config is not None:
            try:
                all_gcs = fetch_gift_cards(
                    shopify_config,
                    conn=conn,
                    lookback_months=gift_card_lookback_months,
                )
                # Only keep gift cards denominated in this company's currency
                # (SL=EUR, LTD=GBP, INC=USD) — the Shopify API returns all currencies.
                _gc_from_api = [gc for gc in all_gcs if gc.currency == currency]
            except Exception as exc:  # noqa: BLE001
                print(
                    f"[recon] WARNING: could not fetch gift cards from Shopify API: {exc}",
                    flush=True,
                )

    # Build lookup maps
    pedido_id_map: dict[str, str] = {r["order_name"]: r["pedido_id"] for r in pedido_rows}
    # Numeric Shopify order_id for B2B orders (pedido_id = order_name like "AS-XXXXX")
    b2b_shopify_id_map: dict[str, str] = {
        r["pedido_id"]: r["shopify_numeric_id"] for r in b2b_shopify_id_rows
    }
    gift_card_orders: set[str] = {r["order_name"] for r in gift_card_rows}
    cb_acct_map: dict[str, dict] = {r["order_name"]: dict(r) for r in cb_acct_rows}

    # -- Payment dicts (built first so mixed-gateway logic can reference them) --
    shopify_pay: dict[str, dict] = {r["order_name"]: dict(r) for r in shopify_pay_rows}
    paypal_pay: dict[str, dict] = {r["order_name"]: dict(r) for r in paypal_pay_rows}

    card_movements = []
    for r in issued:
        name = r["name"]
        if any(a["order_name"] == name for a in acct_rows):
            continue
        channels = [pay for pay in (shopify_pay, paypal_pay) if name in pay]
        if len(channels) == 1 and channels[0][name]["importe_pago"] == r["gross"] > 0:
            card_movements.append(dict(name=name, kind="Issue", amount=r["gross"], allocated=None))
            del channels[0][name]
        elif r["period"] == period_yyyymm:
            card_movements.append(dict(name=name, kind="Issue pending", amount=r["gross"], allocated=None))

    card_accounted = {r["order_name"]: r["total"] for r in gift_card_only_rows}
    for r in acct_rows:
        if r["gift_card"]:
            name = r["order_name"]
            card_accounted[name] = _split_card(r, cards.get(name))
    for name, amount in card_accounted.items():
        card_movements.append(dict(name=name, kind="Redeem / refund", amount=cards.get(name), allocated=amount))

    # -- Accounting dict, split by channel --
    # payment_gateway_names lists ALL attempted gateways (including failed ones),
    # so an order with ["shopify_payments","paypal"] means one gateway failed and
    # the other succeeded. We assign the accounting entry to whichever channel
    # actually has the charge in the payment tables.
    shopify_acct: dict[str, dict] = {}
    paypal_acct: dict[str, dict] = {}
    for r in acct_rows:
        gw = _parse_gateways(r.get("gateways_raw"))
        has_shopify = "shopify_payments" in gw
        has_paypal  = "paypal" in gw
        if has_shopify and has_paypal:
            # Mixed gateway: follow where the actual charge landed
            in_shopify_pay = r["order_name"] in shopify_pay
            in_paypal_pay  = r["order_name"] in paypal_pay
            if in_paypal_pay and not in_shopify_pay:
                paypal_acct[r["order_name"]] = dict(r)
            elif in_shopify_pay and not in_paypal_pay:
                shopify_acct[r["order_name"]] = dict(r)
            elif r["gift_card"]:
                # Ambiguous split: refuse to double-book or guess the cash leg.
                if r["importe_contab"]:
                    raise ValueError(f"Unresolved mixed gift-card payment: {r['order_name']}")
            else:
                # Both or neither: add to both channels
                shopify_acct[r["order_name"]] = dict(r)
                paypal_acct[r["order_name"]] = dict(r)
        else:
            if has_shopify:
                shopify_acct[r["order_name"]] = dict(r)
            if has_paypal:
                paypal_acct[r["order_name"]] = dict(r)

    def _make_row(a: dict | None, p: dict | None, name: str) -> ReconciliationRow:
        accounting_amount = _qdec(a["importe_contab"]) if a else None
        payment_amount    = _qdec(_dec(p["importe_pago"])) if p else None
        diff: Decimal | None = None
        if accounting_amount is not None and payment_amount is not None:
            diff = (payment_amount - accounting_amount).quantize(Decimal("0.01"))
        url = _shopify_url(pedido_id_map.get(name), p["order_id"] if p else None)
        return ReconciliationRow(
            order_name=name,
            order_date=str(a["order_date"]) if a else None,
            shipping_country_code=str(a["shipping_country_code"]) if a else None,
            currency=str(a["currency"]) if a else None,
            accounting_amount=accounting_amount,
            payment_amount=payment_amount,
            diff=diff,
            shopify_url=url,
            is_gift_card=(name in gift_card_orders) or (bool(a.get("gift_card")) if a else False),
            is_chargeback=bool(p.get("tiene_chargeback")) if p else False,
            chargeback_status=str(p["chargeback_status"]) if p and p.get("chargeback_status") else None,
        )

    def _reconcile(
        acct: dict[str, dict],
        pay: dict[str, dict],
    ) -> ChannelReconciliation:
        acct = group_exchange_entries(acct, exchange_groups, "importe_contab")
        pay = group_exchange_entries(pay, exchange_groups, "importe_pago")
        all_names = set(acct.keys()) | set(pay.keys())
        result = ChannelReconciliation()
        for name in sorted(all_names):
            a, p = acct.get(name), pay.get(name)
            row = _make_row(a, p, name)
            if a and not p and row.accounting_amount:
                result.only_accounting.append(row)
            elif p and not a:
                if row.payment_amount:
                    result.only_payment.append(row)
            elif a and p:
                if row.diff is not None and abs(row.diff) > Decimal("0.01"):
                    result.amount_diff.append(row)
        result.amount_diff.sort(
            key=lambda r: abs(r.diff or Decimal("0")), reverse=True
        )
        return result

    # -- Chargeback inventory --
    chargeback_inventory: list[ChargebackInventoryRow] = []

    grouped = {}
    dispute_movements = []
    for r in disputes:
        kind = r["event"]
        amt = _qdec(r["amount"]) or Decimal(0)
        fee = _qdec(r["fee"]) or Decimal(0)
        if kind in {"T0114", "chargeback_fee"}:
            fee, amt = -amt, Decimal(0)
        elif kind in {"T1110", "T1111"} or (kind == "T1106" and r["state"] != "S"):
            amt = fee = Decimal(0)
        if r["day"].strftime("%Y%m") == period_yyyymm:
            dispute_movements.append(dict(r, principal=amt, fee_cost=fee))
        if not r["order_name"] or kind in {"T0114", "chargeback_fee"}:
            continue
        if r["currency"] != currency:
            continue  # never combine foreign principal in a local-currency total
        key = (r["channel"], r["order_name"])
        if kind == "T1111" and key not in grouped:
            continue
        item = grouped.setdefault(key, dict(debit=Decimal(0), credit=Decimal(0), start=None, end=None))
        if amt < 0 or kind == "T1110":
            item["start"] = item["start"] or r["day"]
            item["debit"] += amt
        elif amt > 0:
            item["end"] = r["day"]
            item["credit"] += amt
        if kind == "T1110":
            item["hold"] = r["amount"]
        if kind == "T1111":
            item.pop("hold", None)
        if kind == "T1106" and amt < 0:
            item["reversed"] = True
        item["id"] = r["order_id"]

    today = datetime.now(ZoneInfo("Europe/Madrid")).date()
    for (channel, name), item in grouped.items():
        acct = cb_acct_map.get(name)
        start, end = item["start"], item["end"]
        debit, credit = item["debit"], item["credit"]
        days = ((end if end and debit + credit == 0 else today) - start).days if start else None
        status = _dispute_status(debit, credit, days)
        if item.get("reversed") and debit + credit < 0:
            status = "Payment reversed"
        elif not debit and item.get("hold"):
            status = CB_OPEN
        chargeback_inventory.append(ChargebackInventoryRow(
            channel=channel, order_name=name,
            order_date=str(acct["order_date"]) if acct else None,
            shipping_country_code=acct["shipping_country_code"] if acct else None,
            currency=currency,
            accounting_amount=_qdec(acct["importe_contab"]) if acct else None,
            withdrawal_date=start.strftime("%d/%m/%Y") if start else None,
            withdrawal_amount=debit or None,
            reversal_date=end.strftime("%d/%m/%Y") if end else None,
            reversal_amount=credit or None, net_impact=debit + credit, days_open=days,
            status=status, shopify_url=_shopify_url(pedido_id_map.get(name), item["id"]),
        ))
    chargeback_inventory.sort(key=lambda x: (x.status == CB_WON, x.order_name))

    b2b_orders: list[B2BOrderRow] = [
        B2BOrderRow(
            order_name=r["order_name"],
            order_date=str(r["order_date"]) if r["order_date"] else None,
            shipping_country_code=str(r["shipping_country_code"]) if r["shipping_country_code"] else None,
            category=str(r["tags"]) if r["tags"] else None,
            vat_pct=_qdec(r["tax_rate"]) or Decimal("0"),
            base=_qdec(r["base"]) or Decimal("0"),
            vat=_qdec(r["iva"]) or Decimal("0"),
            total=_qdec(r["total"]) or Decimal("0"),
            shopify_url=_shopify_url(
                b2b_shopify_id_map.get(r["order_name"])
                or pedido_id_map.get(r["order_name"]),
                None,
            ),
        )
        for r in b2b_rows
    ]

    # Grand totals (all orders, including matching ones) for the summary sheet
    _D0 = Decimal("0")
    shopify_recon = _reconcile(shopify_acct, shopify_pay)
    paypal_recon  = _reconcile(paypal_acct,  paypal_pay)

    shopify_accounting_total = sum(
        (_qdec(v["importe_contab"]) or _D0 for v in shopify_acct.values()), _D0
    ).quantize(Decimal("0.01"))
    shopify_payment_total = sum(
        (_qdec(_dec(v["importe_pago"])) or _D0 for v in shopify_pay.values()), _D0
    ).quantize(Decimal("0.01"))
    paypal_accounting_total = sum(
        (_qdec(v["importe_contab"]) or _D0 for v in paypal_acct.values()), _D0
    ).quantize(Decimal("0.01"))
    paypal_payment_total = sum(
        (_qdec(_dec(v["importe_pago"])) or _D0 for v in paypal_pay.values()), _D0
    ).quantize(Decimal("0.01"))
    gift_card_accounting_total = sum(card_accounted.values(), _D0)
    gift_card_payment_total = sum((cards.get(name) or _D0 for name in card_accounted), _D0)

    exchange_operations = []
    for family in exchange_groups:
        if not family.intersection(set(shopify_acct) | set(paypal_acct) | set(shopify_pay) | set(paypal_pay)):
            continue
        accounting = sum((_dec(r["importe_contab"]) for r in acct_rows if r["order_name"] in family), _D0)
        payment = sum((_dec(rows[n]["importe_pago"]) for rows in (shopify_pay, paypal_pay)
                       for n in family if n in rows), _D0)
        exchange_operations.append({"orders": sorted(family), "accounting_gross": accounting,
                                    "payout_gross": payment, "difference": payment - accounting})

    return ReconciliationReport(
        period_yyyymm=period_yyyymm,
        company_code=company_code,
        shopify=shopify_recon,
        paypal=paypal_recon,
        chargeback_inventory=chargeback_inventory,
        b2b_orders=b2b_orders,
        gift_card_inventory=_gc_from_api,
        shopify_accounting_total=shopify_accounting_total,
        shopify_payment_total=shopify_payment_total,
        paypal_accounting_total=paypal_accounting_total,
        paypal_payment_total=paypal_payment_total,
        gift_card_accounting_total=gift_card_accounting_total,
        gift_card_payment_total=gift_card_payment_total,
        exchange_operations=exchange_operations,
        card_movements=card_movements,
        dispute_movements=dispute_movements,
    )
