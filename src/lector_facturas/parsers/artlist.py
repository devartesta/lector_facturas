"""Artlist invoices: book the invoice total, not the amount paid after credits."""
from dataclasses import replace
from pathlib import Path
from pypdf import PdfReader
from lector_facturas.parsers.producthero import ProductheroInvoice, parse_producthero_text


def parse_artlist_pdf(path: Path) -> ProductheroInvoice:
    text='\n'.join(p.extract_text() or '' for p in PdfReader(path).pages)
    return parse_artlist_text(text,original_filename=path.name)


def parse_artlist_text(text: str, *, original_filename: str) -> ProductheroInvoice:
    if 'Artlist UK Ltd' not in text or 'ESB67503250' not in text:
        raise ValueError('Artlist issuer or SL customer not verified')
    parsed=parse_producthero_text(text,original_filename=original_filename)
    return replace(parsed,supplier_code='ARTLIST',supplier_name='ARTLIST',
                   issuer_company_name='ARTLIST UK LTD',parser_name='artlist')
