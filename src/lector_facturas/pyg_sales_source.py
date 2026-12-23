"""One verified open accounting cut for the PyG and the monthly reports."""
from collections import defaultdict
from datetime import datetime
import logging
import os
from zoneinfo import ZoneInfo

from lector_facturas.period_lock import is_sales_period_closed

LOG = logging.getLogger(__name__)
FIELDS = ('shown_gross_presentment','shown_tax_presentment','shown_net_presentment')
CURRENCIES = {'SL':'EUR','LTD':'GBP','INC':'USD'}

# Only the native-currency sales freeze may separate an FX warning on a
# payment from a complete, already valued sale. Never clear the payment alert.
_PAYMENT_ONLY_REVIEW = """
    a.status='review' AND (a.details->>'unidentified_payments')::int=0
    AND (a.details->>'missing_fx')::int>0
    AND a.details - ARRAY['periods','missing_fx','unidentified_payments']='{}'::jsonb
    AND (a.details->>'missing_fx')::int=(
        SELECT count(*) FROM sales.book_balances p
        WHERE p.period=%(period)s AND p.rate_eur IS NULL
          AND p.gross IS NULL AND p.net IS NULL AND p.tax IS NULL
          AND coalesce(p.paid,p.unsettled) IS NOT NULL
          AND EXISTS (SELECT FROM sales.book_balances s
                      WHERE (s.period,s.company,s.order_name)=(p.period,p.company,p.order_name)
                        AND s.currency<>p.currency AND s.net IS NOT NULL AND s.rate_eur>0))
    AND NOT EXISTS (SELECT FROM sales.book_balances s
                    WHERE s.period=%(period)s AND s.net IS NOT NULL
                      AND coalesce(s.rate_eur,0)<=0)
"""


def enabled(period):
    return (os.getenv('PYG_ARTESTA_SALES') == '1'
            and period <= datetime.now(ZoneInfo('Europe/Madrid')).strftime('%Y%m')
            and not is_sales_period_closed(period))


def _live_rows(conn, company, period, *, detail=False, deadline=None):
    """All or nothing: reconcile each reference to the same committed ledger.

    Neither payment-only records nor Shopify operational events are revenue.
    The November carry and other timing corrections are applied by the caller.
    """
    if deadline is None and not enabled(period):
        return []
    currency = CURRENCIES[company]
    verified = "a.status='ok'"
    if detail and deadline is not None:
        verified += f" OR ({_PAYMENT_ONLY_REVIEW})"
    select = """upper(b.country) country,sum(b.net) amount_net,count(*) n,
                (SELECT count(*) FROM books) expected"""
    group = "GROUP BY upper(b.country)"
    metadata = ""
    if detail:
        select = """upper(b.country) country,1 n,(SELECT count(*) FROM books) expected,
            b.period order_month_yyyymm,b.order_name,b.currency payment_currency,
            b.gross shown_gross_presentment,b.tax shown_tax_presentment,b.net shown_net_presentment,
            b.gross-b.tax-b.net descuadre,m.order_id,m.order_date,m.shipping_state_code,
            m.payment_gateway_names,m.standard_rate,m.tax_rate,m.is_rever_tag,m.is_mirakl_tag,
            0 is_hannun_tag,b.calculation_id"""
        metadata = """JOIN sales.pyg_order_metadata m
                    ON (m.period,m.company,m.order_name,m.calculation_id)=
                       (b.period,b.company,b.order_name,b.calculation_id)"""
        group = "ORDER BY b.order_name"
    try:
        with conn.transaction():
            if company=='LTD' and conn.execute("""
                SELECT 1 FROM finance.pyg_ltd_sales_detail
                WHERE order_month_yyyymm=%s AND source<>'legacy_aggregate' LIMIT 1
            """,(period,)).fetchone():
                return []  # Reviewed UK exchanges stay on their managed source.
            rows = conn.execute(f"""
                WITH books AS MATERIALIZED (
                    SELECT order_name,currency,gross,tax,net FROM sales.book_balances
                    WHERE period=%(period)s AND company=%(company)s AND net IS NOT NULL
                )
                SELECT {select}
                FROM sales.pyg_book_balances b
                JOIN sales.validation_status l ON l.job='pyg_input' AND l.id=b.calculation_id
                JOIN sales.validation_status a ON a.job='balances' AND a.id=(l.details->>'book_id')::bigint
                JOIN books USING(order_name,currency,gross,tax,net)
                {metadata}
                WHERE l.status='ok' AND ({verified})
                  AND a.started_at>=coalesce(%(deadline)s::timestamptz,clock_timestamp())-interval '35 minutes'
                  AND (%(deadline)s::timestamptz IS NULL OR
                       (clock_timestamp()>=%(deadline)s AND a.finished_at<%(deadline)s
                        AND l.finished_at<%(deadline)s))
                  AND b.period=%(period)s AND b.company=%(company)s AND b.currency=%(currency)s
                  AND NOT EXISTS (SELECT FROM finance.sales_period_freezes
                                  WHERE period_yyyymm=b.period AND company_code=b.company)
                  AND NOT EXISTS (SELECT FROM sales.period_closes
                                  WHERE period=b.period AND company=b.company)
                {group}
            """, {'period':period,'company':company,'currency':currency,'deadline':deadline}).fetchall()
        if (not rows or sum(r['n'] for r in rows)!=rows[0]['expected']
                or any(not r['country'] or {'GB':'LTD','US':'INC'}.get(r['country'],'SL')!=company for r in rows)):
            LOG.warning('PyG live %s unavailable or incomplete period=%s',company,period)
            return []
        LOG.info('PyG source=live-books company=%s period=%s orders=%s',company,period,rows[0]['expected'])
        if detail:
            if len({r['calculation_id'] for r in rows}) != 1:
                raise ValueError("Mixed accounting calculations")
            for row in rows:
                row['shipping_country_code'] = row.pop('country')
                row.pop('expected')
                row.pop('n')
            _index(rows, currency)
            return rows
        return [dict(order_month_yyyymm=period,shipping_country_code=r['country'],
                     payment_currency=currency,amount_net=r['amount_net']) for r in rows]
    except Exception as exc:
        LOG.warning('PyG live %s fallback period=%s error=%s',company,period,type(exc).__name__)
        return []


def live_sl_totals(conn, period):
    return _live_rows(conn, 'SL', period)


def live_report_detail(conn, company, period):
    if not enabled(period):
        return None
    rows = _live_rows(conn, company, period, detail=True)
    if rows:
        return rows
    if company=='LTD':
        from lector_facturas.ltd_sales_accounting import collect_ltd_accounting_detail
        managed = collect_ltd_accounting_detail(conn,period=period)
        if managed:
            return managed
    raise RuntimeError(f"No complete verified PyG detail for {company}/{period}; publication blocked")


def _index(rows, currency):
    result = {}
    for row in rows:
        key = row['order_name']
        if not key or key in result or row['payment_currency'] != currency:
            raise ValueError('Missing or duplicate reference or invalid currency')
        amounts = tuple(row[k] for k in FIELDS)
        if None in amounts:
            raise ValueError('Missing amount')
        result[key] = ((row['shipping_country_code'] or 'XX').upper(), *amounts)
    return result


def _candidate(conn, company, period):
    # A single committed calculation. No operational totals or FX conversion.
    return conn.execute("""
        SELECT b.order_name,b.country shipping_country_code,b.currency payment_currency,
               b.gross shown_gross_presentment,b.tax shown_tax_presentment,b.net shown_net_presentment
        FROM sales.pyg_book_balances b
        JOIN sales.validation_status l ON l.job='pyg_input' AND l.id=b.calculation_id
        WHERE l.status='ok' AND l.started_at>=clock_timestamp()-interval '35 minutes'
          AND b.company=%s AND b.period=%s
          AND NOT EXISTS (SELECT FROM finance.sales_period_freezes WHERE period_yyyymm=b.period
                            AND company_code=b.company)
          AND NOT EXISTS (SELECT FROM sales.period_closes WHERE period=b.period AND company=b.company)
    """,(company,period)).fetchall()


def _match(company,period,old,new):
    currency = CURRENCIES[company]
    a,b = _index(old,currency),_index(new,currency)
    if not a or a!=b:
        changed = sum(a.get(k)!=b.get(k) for k in a.keys()|b.keys())
        LOG.warning('PyG source=legacy company=%s period=%s mismatched=%s old=%s new=%s',
                    company,period,changed,len(a),len(b))
        return False
    return True


def sl_detail(conn, rows):
    groups = defaultdict(list)
    for row in rows:
        groups[str(row['order_month_yyyymm'])].append(row)
    for period, group in groups.items():
        if not enabled(period):
            continue
        try:
            with conn.transaction():
                new = _candidate(conn,'SL',period)
                if _match('SL',period,group,new):
                    groups[period] = [dict(r,order_month_yyyymm=period) for r in new]
                    LOG.info('PyG source=artesta-sales company=SL period=%s orders=%s',period,len(new))
        except Exception as exc:
            LOG.warning('PyG source=legacy company=SL period=%s error=%s',period,type(exc).__name__)
    return [row for group in groups.values() for row in group]


def _reference(conn,company,period):
    from lector_facturas.inc_sales_accounting import payout_backed_sales_detail_sql
    if company=='LTD':
        detail = conn.execute("""SELECT order_name,'GB' shipping_country_code,'GBP' payment_currency,
              gross shown_gross_presentment,tax shown_tax_presentment,net shown_net_presentment,source
              FROM finance.pyg_ltd_sales_detail WHERE order_month_yyyymm=%s""",(period,)).fetchall()
        if detail and not any(r['source']=='legacy_aggregate' for r in detail):
            return detail
    # In aggregate-only LTD months also verify the published gross and VAT.
    rows = conn.execute(payout_backed_sales_detail_sql(period,company)).fetchall()
    if company=='LTD':
        for field in FIELDS:
            if not detail or sum(r[field] for r in detail)!=sum(r[field] for r in rows):
                raise ValueError('LTD detail differs from aggregate')
    return rows


def native_totals(conn, company, sales, *, year=None):
    # The caller already loaded the original amounts. Never modify closed rows
    # or a different company/month when an input is late or unavailable.
    result = []
    seen = set()
    for row in sales:
        period = str(row['order_month_yyyymm'])
        seen.add(period)
        if enabled(period):
            live = _live_rows(conn,company,period)
            if live:
                result.extend(live)
                continue
            try:
                with conn.transaction():
                    new = _candidate(conn,company,period)
                    if new:
                        old = _reference(conn,company,period)
                        net = sum(r['shown_net_presentment'] for r in new)
                        if (row['payment_currency']==CURRENCIES[company] and net==row['amount_net']
                                and _match(company,period,old,new)):
                            row = dict(row,amount_net=net)
                            LOG.info('PyG source=artesta-sales company=%s period=%s orders=%s',
                                     company,period,len(new))
                        else:
                            LOG.warning('PyG source=legacy company=%s period=%s mismatch',company,period)
                    else:
                        LOG.warning('PyG source=legacy company=%s period=%s unavailable',company,period)
            except Exception as exc:
                LOG.warning('PyG source=legacy company=%s period=%s error=%s',company,period,type(exc).__name__)
        result.append(row)
    if year:
        for month in range(1,13):
            period = f'{year}{month:02}'
            if period not in seen and enabled(period):
                result.extend(_live_rows(conn,company,period))
    return result
