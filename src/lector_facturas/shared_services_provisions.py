"""Keep intercompany accruals only until the corresponding invoice is booked."""


def filter_shared_services_provisions(rows):
    def provision(row):
        return str(row.get('invoice_number') or '').startswith('SS-PROV-')

    def key(row):
        return row.get('company_code', ''), row.get('period_yyyymm')

    invoiced = {key(row) for row in rows
                if row.get('supplier_code') == 'SHAREDSERVICESSL' and not provision(row)}
    return [row for row in rows if not (
        row.get('supplier_code') == 'SHAREDSERVICESSL' and provision(row) and key(row) in invoiced)]
