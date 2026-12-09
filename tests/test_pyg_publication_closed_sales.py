from io import BytesIO
import pytest
from openpyxl import Workbook
from lector_facturas.pyg_sync import _assert_closed_pyg_sales_unchanged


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
