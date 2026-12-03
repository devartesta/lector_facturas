"""WhatsApp Business threshold invoices, separate from advertising invoices."""
from datetime import datetime
from decimal import Decimal,ROUND_HALF_UP
from pathlib import Path
import re
from pypdf import PdfReader
from lector_facturas.parsers.producthero import ProductheroInvoice


def parse_metawhatsapp_pdf(path: Path) -> ProductheroInvoice:
    text='\n'.join(p.extract_text() or '' for p in PdfReader(path).pages)
    return parse_metawhatsapp_text(text,original_filename=path.name)


def parse_metawhatsapp_text(text: str, *, original_filename: str) -> ProductheroInvoice:
    if 'WhatsApp Business Account' not in text or 'ESB67503250' not in text:
        raise ValueError('WhatsApp product and SL customer must be verified')
    def field(pattern):
        match=re.search(pattern,text,re.I)
        if not match:raise ValueError('Missing WhatsApp invoice field: '+pattern)
        return match.group(1)
    number=field(r'VAT Invoice\s*#\s*(WAMSG-[\d-]+)')
    day=datetime.strptime(field(r'Transaction Date\s*([A-Za-z]{3} \d{1,2}, \d{4})'),'%b %d, %Y').date()
    gross=Decimal(field(r'\bPaid\s*€([\d,.]+)').replace(',',''))
    vat=Decimal(field(r'\bTax:\s*€([\d,.]+)').replace(',',''))
    net=gross-vat
    if net<0:raise ValueError('WhatsApp tax exceeds invoice total')
    rate=(vat/net*100).quantize(Decimal('.01'),rounding=ROUND_HALF_UP) if net else Decimal(0)
    return ProductheroInvoice('METAWHATSAPP','METAWHATSAPP','META PLATFORMS IRELAND LIMITED',
        'ARTESTA STORE, S.L.',number,day,day,day,day.strftime('%Y%m'),'EUR',rate,gross,vat,net,
        original_filename,'',parser_name='metawhatsapp')
