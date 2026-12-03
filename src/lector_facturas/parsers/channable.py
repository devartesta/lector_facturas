"""Canonical Channable supplier, including historical Producthero invoices."""
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import re
from pypdf import PdfReader
from lector_facturas.parsers.producthero import ProductheroInvoice, parse_producthero_text


def parse_channable_pdf(path: Path) -> ProductheroInvoice:
    text = '\n'.join(p.extract_text() or '' for p in PdfReader(path).pages)
    return parse_channable_text(text, original_filename=path.name)


def parse_channable_text(text: str, *, original_filename: str) -> ProductheroInvoice:
    if 'channable' not in text.lower():
        return parse_producthero_text(text, original_filename=original_filename)
    text=text.replace('\xa0',' ')
    def field(pattern):
        match=re.search(pattern,text,re.I)
        if not match:raise ValueError('Missing Channable invoice field: '+pattern)
        return match.group(1)
    number=field(r'Factura\s*#\s*(\d+?)(?=\s*\d{1,2} [A-Za-z]+, \d{4})')
    invoice_date=datetime.strptime(field(r'(\d{1,2} [A-Za-z]+, \d{4})'),'%d %B, %Y').date()
    period=re.search(r'INVOICE FOR\s+(\d{2})\s*-\s*(\d{2})\s+([A-Za-z]{3})\s+(\d{4})',text,re.I)
    if not period:raise ValueError('Missing Channable service period')
    start=datetime.strptime(f'{period[1]} {period[3]} {period[4]}','%d %b %Y').date()
    end=datetime.strptime(f'{period[2]} {period[3]} {period[4]}','%d %b %Y').date()
    net=Decimal(field(r'SUBTOTAL\s*€\s*([\d,.]+)').replace(',',''))
    vat=Decimal(field(r'TAX\s*\([\d.]+%\)\s*€\s*([\d,.]+)').replace(',',''))
    gross=Decimal(field(r'\bTOTAL\s*€\s*([\d,.]+)').replace(',',''))
    rate=Decimal(field(r'TAX\s*\(([\d.]+)%\)'))
    if net+vat!=gross:raise ValueError('Channable totals do not reconcile')
    return ProductheroInvoice('CHANNABLE','CHANNABLE','CHANNABLE IBERIA S.L.','ARTESTA STORE, S.L.',
        number,invoice_date,start,end,start.strftime('%Y%m'),'EUR',rate,gross,vat,net,
        original_filename,'invoices@channable.com',parser_name='channable')
