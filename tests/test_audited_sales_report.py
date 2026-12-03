from io import BytesIO

from openpyxl import Workbook

from lector_facturas.pyg_sync import _audited_sales_report_unchanged


def workbook(*, audit=False, amount=100, formula='=B2*2', generated='one'):
    wb = Workbook()
    ws = wb.active
    ws.title = 'Detail'
    ws['A1'] = 'Report Generated: ' + generated
    ws['A2'] = 'AS-1'
    ws['B2'] = amount
    ws['C2'] = formula
    if audit:
        wb.create_sheet('Cuadre')
        wb.create_sheet('Casos cuadre')
    output = BytesIO()
    wb.save(output)
    return output.getvalue()


def test_keep_audit_only_when_underlying_values_and_formulas_match():
    reviewed = workbook(audit=True)
    assert _audited_sales_report_unchanged(reviewed, workbook(generated='two'))
    assert not _audited_sales_report_unchanged(reviewed, workbook(amount=100.01))
    assert not _audited_sales_report_unchanged(reviewed, workbook(formula='=B2*3'))
    assert not _audited_sales_report_unchanged(workbook(), workbook())
