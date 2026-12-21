from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from lector_facturas.api.store import ReviewStore
from lector_facturas.pyg_consolidated_workbook import build_pyg_consolidated_workbook, collect_pyg_consolidated_data, default_output_path as default_output_path_consolidated
from lector_facturas.google_drive import GoogleDriveClient, is_file_read_only
from lector_facturas.pyg_inc_workbook import build_pyg_inc_workbook, collect_pyg_inc_data, default_output_path as default_output_path_inc
from lector_facturas.pyg_ltd_workbook import build_pyg_ltd_workbook, collect_pyg_ltd_data, default_output_path as default_output_path_ltd
from lector_facturas.pyg_sl_workbook import build_pyg_sl_workbook, collect_pyg_sl_data, default_output_path
from lector_facturas.payment_fee_detail_workbook import build_payment_fee_detail_workbook, collect_payment_fee_detail, default_output_path as default_payment_fee_output_path
from lector_facturas.settings import AppSettings
from lector_facturas.stock_detail_workbook import StockDetailBundle, collect_stock_detail, build_stock_detail_bytes
from lector_facturas.payment_reconciliation import build_reconciliation
from lector_facturas.payment_reconciliation_workbook import build_reconciliation_workbook
from lector_facturas.folder_structure import ENTITY_ALIASES
from lector_facturas.supply_stock import refresh_frame_consumption_month
from lector_facturas.period_lock import is_period_frozen, is_sales_period_closed


def _publish_open_report(client, database_url, company, period, folder_id, name, existing, content):
    """Recheck after generation: the report may have crossed the cutoff."""
    if len(existing) > 1:
        raise ValueError(f"Multiple Drive publications for {name}; manual review required")
    if existing and is_file_read_only(client.get_file(str(existing[0]["id"]))):
        raise ValueError(f"Drive publication locked: {name}")
    if _is_sales_period_frozen(database_url=database_url, company_code=company, period_yyyymm=period):
        raise ValueError(f"Sales period {company}/{period} is closed; cannot publish {name}")
    if existing:
        return client.update_workbook(file_id=str(existing[0]["id"]), content=content)
    return client.upload_file(
        name=name, parent_id=folder_id, content=content,
        mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


def _audited_sales_report_unchanged(previous: bytes, generated: bytes) -> bool:
    """Keep a reviewed workbook when regeneration only changes its timestamp.

    A changed accounting or payment cell still requires normal regeneration.
    Compare formulas as well as values; cached formula results are irrelevant.
    """
    from io import BytesIO
    from openpyxl import load_workbook

    old = load_workbook(BytesIO(previous), read_only=True, data_only=False)
    new = None
    try:
        audit_tabs = {"Cuadre", "Casos cuadre"}
        if not audit_tabs.issubset(old.sheetnames):
            return False
        new = load_workbook(BytesIO(generated), read_only=True, data_only=False)
        originals = [name for name in old.sheetnames if name not in audit_tabs]
        if originals != new.sheetnames:
            return False

        def contents(sheet):
            return [
                (r, c, value)
                for r, row in enumerate(sheet.values, 1)
                for c, value in enumerate(row, 1)
                if value is not None
                and not (r == 1 and c == 1 and isinstance(value, str)
                         and ("Generated:" in value or "Generado:" in value))
            ]

        return all(contents(old[name]) == contents(new[name]) for name in originals)
    finally:
        old.close()
        if new is not None:
            new.close()


def _assert_closed_pyg_sales_unchanged(previous: bytes, generated: bytes) -> None:
    """An expense publication must not replace closed sales with live data."""
    from io import BytesIO
    import re
    from openpyxl import load_workbook

    def closed_rows(content):
        workbook = load_workbook(BytesIO(content), read_only=True, data_only=False)
        result = {}
        try:
            for name in workbook.sheetnames:
                if not (name.startswith("i-shopify-") or name in {"i-sl", "i-ltd", "i-inc"}
                        or (name == "fx-rates" and "i-sl" in workbook.sheetnames)):
                    continue
                for row in workbook[name].values:
                    period = str(row[0] or "")
                    if not re.fullmatch(r"[0-9]{6}", period) or not is_sales_period_closed(period):
                        continue
                    if name in {"i-sl", "i-ltd", "i-inc"} and not str(row[1] or "").startswith(("product_sales", "shopify", "marketplace", "rappel", "supplies", "services")):
                        continue
                    values = list(row)
                    while values and values[-1] is None:
                        values.pop()
                    result.setdefault((name, period), []).append(tuple(values))
            return {key: sorted(rows, key=repr) for key, rows in result.items()}
        finally:
            workbook.close()

    old, new = closed_rows(previous), closed_rows(generated)
    changed = sorted({period for (name, period) in old.keys() | new.keys()
                      if old.get((name, period), []) != new.get((name, period), [])})
    if changed:
        raise RuntimeError("Closed PYG sales differ from the published Excel; publication refused: " + ", ".join(changed))



@dataclass(frozen=True)
class PygSlSyncResult:
    year: int
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    local_output_path: str
    replaced_file_ids: tuple[str, ...]


@dataclass(frozen=True)
class PygIncSyncResult:
    year: int
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    local_output_path: str
    replaced_file_ids: tuple[str, ...]


@dataclass(frozen=True)
class PygLtdSyncResult:
    year: int
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    local_output_path: str
    replaced_file_ids: tuple[str, ...]


@dataclass(frozen=True)
class PygConsolidatedSyncResult:
    year: int
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    local_output_path: str
    replaced_file_ids: tuple[str, ...]


@dataclass(frozen=True)
class PaymentFeeDetailSyncResult:
    company_code: str
    period_yyyymm: str
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    local_output_path: str
    replaced_file_ids: tuple[str, ...]


def _published_pyg(client, folder, name):
    files = client.list_files(parent_id=folder, name=name)
    if len(files) > 1:
        raise ValueError(f"Ambiguous published PyG: {name}")
    if not files:
        return None, None
    file_id = str(files[0]["id"])
    return file_id, client.download_file_bytes(file_id=file_id)


def _publish_pyg_revision(client, folder, name, publication, content):
    file_id, previous = publication
    if previous is not None:
        _assert_closed_pyg_sales_unchanged(previous, content)
        if is_file_read_only(client.get_file(file_id)):
            raise ValueError(f"Drive publication locked: {name}")
    if _published_pyg(client, folder, name) != publication:
        raise ValueError(f"Concurrent PyG change: {name}")
    if file_id:
        return client.update_workbook(file_id=file_id, content=content)
    return client.upload_file(name=name, parent_id=folder, content=content,
                              mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")


def sync_pyg_sl_to_drive(
    *,
    settings: AppSettings,
    year: int,
    drive_folder_id: str | None = None,
    file_name: str | None = None,
    output_root: Path | None = None,
) -> PygSlSyncResult:
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("Google Drive root folder is not configured.")
    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")
    _normalize_sl_sales_year(database_url=database_url, year=year)
    _rebuild_payment_fee_summaries(database_url=database_url, company_codes=("SL",))

    root = output_root or Path(__file__).resolve().parents[2]
    output_path = default_output_path(root, year)
    client = GoogleDriveClient(settings.to_drive_config())
    target_folder_id = drive_folder_id or settings.drive_root_folder_id
    target_name = file_name or f"pyg_sl_{year}.xlsx"
    publication = _published_pyg(client, target_folder_id, target_name)
    previous_sl = publication[1]
    if previous_sl is None and is_sales_period_closed(f"{year}01"):
        raise ValueError("Missing published SL PyG; refusing to reconstruct closed sales")
    bundle = collect_pyg_sl_data(year=year, database_url=database_url, published=previous_sl)
    build_pyg_sl_workbook(bundle, output_path)
    created = _publish_pyg_revision(client, target_folder_id, target_name, publication, output_path.read_bytes())
    return PygSlSyncResult(
        year=year,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        local_output_path=str(output_path),
        replaced_file_ids=(publication[0],) if publication[0] else (),
    )


def sync_pyg_inc_to_drive(
    *,
    settings: AppSettings,
    year: int,
    drive_folder_id: str | None = None,
    file_name: str | None = None,
    output_root: Path | None = None,
) -> PygIncSyncResult:
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("Google Drive root folder is not configured.")
    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")
    _rebuild_payment_fee_summaries(database_url=database_url, company_codes=("INC",))
    _refresh_frame_stock_for_pyg_year(
        database_url=database_url,
        year=year,
        fabricantes=("TGI",),
    )

    root = output_root or Path(__file__).resolve().parents[2]
    output_path = default_output_path_inc(root, year)
    bundle = collect_pyg_inc_data(year=year, database_url=database_url)
    build_pyg_inc_workbook(bundle, output_path)

    client = GoogleDriveClient(settings.to_drive_config())
    target_folder_id = drive_folder_id or settings.drive_root_folder_id
    target_name = file_name or f"pyg_inc_{year}.xlsx"
    existing = client.list_files(parent_id=target_folder_id, name=target_name)
    for item in existing:
        _assert_closed_pyg_sales_unchanged(
            client.download_file_bytes(file_id=str(item["id"])), output_path.read_bytes(),
        )
    for item in existing:
        client.trash_file(file_id=str(item["id"]))
    created = client.upload_file(
        name=target_name,
        parent_id=target_folder_id,
        content=output_path.read_bytes(),
        mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    return PygIncSyncResult(
        year=year,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        local_output_path=str(output_path),
        replaced_file_ids=tuple(str(item["id"]) for item in existing),
    )


def sync_pyg_ltd_to_drive(
    *,
    settings: AppSettings,
    year: int,
    drive_folder_id: str | None = None,
    file_name: str | None = None,
    output_root: Path | None = None,
) -> PygLtdSyncResult:
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("Google Drive root folder is not configured.")
    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")
    _rebuild_payment_fee_summaries(database_url=database_url, company_codes=("LTD",))
    _refresh_frame_stock_for_pyg_year(
        database_url=database_url,
        year=year,
        fabricantes=("Proco",),
    )

    root = output_root or Path(__file__).resolve().parents[2]
    output_path = default_output_path_ltd(root, year)
    bundle = collect_pyg_ltd_data(year=year, database_url=database_url)
    build_pyg_ltd_workbook(bundle, output_path)

    client = GoogleDriveClient(settings.to_drive_config())
    target_folder_id = drive_folder_id or settings.drive_root_folder_id
    target_name = file_name or f"pyg_ltd_{year}.xlsx"
    existing = client.list_files(parent_id=target_folder_id, name=target_name)
    for item in existing:
        _assert_closed_pyg_sales_unchanged(
            client.download_file_bytes(file_id=str(item["id"])), output_path.read_bytes(),
        )
    for item in existing:
        client.trash_file(file_id=str(item["id"]))
    created = client.upload_file(
        name=target_name,
        parent_id=target_folder_id,
        content=output_path.read_bytes(),
        mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    return PygLtdSyncResult(
        year=year,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        local_output_path=str(output_path),
        replaced_file_ids=tuple(str(item["id"]) for item in existing),
    )


def sync_pyg_consolidated_to_drive(
    *,
    settings: AppSettings,
    year: int,
    drive_folder_id: str | None = None,
    file_name: str | None = None,
    output_root: Path | None = None,
) -> PygConsolidatedSyncResult:
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("Google Drive root folder is not configured.")
    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")
    _normalize_sl_sales_year(database_url=database_url, year=year)
    _rebuild_payment_fee_summaries(database_url=database_url, company_codes=("SL", "LTD", "INC"))
    _refresh_frame_stock_for_pyg_year(
        database_url=database_url,
        year=year,
        fabricantes=("Proco", "TGI"),
    )

    root = output_root or Path(__file__).resolve().parents[2]
    output_path = default_output_path_consolidated(root, year)
    client = GoogleDriveClient(settings.to_drive_config())
    target_folder_id = drive_folder_id or settings.drive_root_folder_id
    target_name = file_name or f"pyg_consolidado_{year}.xlsx"
    publication = _published_pyg(client, target_folder_id, target_name)
    previous_sl = _published_pyg(client, target_folder_id, f"pyg_sl_{year}.xlsx")[1]
    if previous_sl is None and is_sales_period_closed(f"{year}01"):
        raise ValueError("Missing published SL PyG; refusing to reconstruct closed sales")
    bundle = collect_pyg_consolidated_data(year=year, database_url=database_url, published_sl=previous_sl)
    build_pyg_consolidated_workbook(bundle, output_path, published=publication[1])
    created = _publish_pyg_revision(client, target_folder_id, target_name, publication, output_path.read_bytes())
    return PygConsolidatedSyncResult(
        year=year,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        local_output_path=str(output_path),
        replaced_file_ids=(publication[0],) if publication[0] else (),
    )


_PAYMENT_FEE_FOLDER_PATH = ["expenses", "cogs", "payment_fees"]


def sync_payment_fee_detail_to_drive(
    *,
    settings: AppSettings,
    company_code: str,
    period_yyyymm: str,
    drive_folder_id: str | None = None,
    file_name: str | None = None,
    output_root: Path | None = None,
) -> PaymentFeeDetailSyncResult:
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("Google Drive root folder is not configured.")

    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")

    normalized_company = company_code.upper()
    entity_name = _COMPANY_ENTITY.get(normalized_company)
    if not entity_name:
        raise ValueError(
            f"Unknown company_code '{company_code}'. Expected one of: {list(_COMPANY_ENTITY)}"
        )

    _rebuild_payment_fee_summaries(database_url=database_url, company_codes=(normalized_company,))

    root = output_root or Path(__file__).resolve().parents[2]
    output_path = default_payment_fee_output_path(root, normalized_company, period_yyyymm)
    bundle = collect_payment_fee_detail(
        company_code=normalized_company,
        period_yyyymm=period_yyyymm,
        database_url=database_url,
    )
    build_payment_fee_detail_workbook(bundle, output_path)

    client = GoogleDriveClient(settings.to_drive_config())

    if drive_folder_id:
        target_folder_id = drive_folder_id
    else:
        year = period_yyyymm[:4]
        folder_id = settings.drive_root_folder_id
        for part in [entity_name, year, period_yyyymm] + _PAYMENT_FEE_FOLDER_PATH:
            folder_id = str(client.ensure_folder(name=part, parent_id=folder_id)["id"])
        target_folder_id = folder_id

    target_name = file_name or f"payment_fees_{normalized_company.lower()}_{period_yyyymm}.xlsx"
    existing = client.list_files(parent_id=target_folder_id, name=target_name)
    for item in existing:
        client.trash_file(file_id=str(item["id"]))
    created = client.upload_file(
        name=target_name,
        parent_id=target_folder_id,
        content=output_path.read_bytes(),
        mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )

    return PaymentFeeDetailSyncResult(
        company_code=normalized_company,
        period_yyyymm=period_yyyymm,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        local_output_path=str(output_path),
        replaced_file_ids=tuple(str(item["id"]) for item in existing),
    )


# ---------------------------------------------------------------------------
# Stock detail sync
# ---------------------------------------------------------------------------

# Maps fabricante -> Drive entity key (used in ENTITY_ALIASES)
FABRICANTE_ENTITY: dict[str, str] = {
    "TGI": "Inc",
    "Proco": "Ltd",
}

DRIVE_ROOT_NAME = "ARTESTA - 6. Finances"


@dataclass(frozen=True)
class StockDetailSyncResult:
    fabricante: str
    mes_yyyymm: str
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str


def sync_stock_detail_to_drive(
    *,
    settings: AppSettings,
    fabricante: str,
    mes_yyyymm: str,
) -> StockDetailSyncResult:
    """Build a per-SKU stock detail xlsx and upload it to the month's
    expenses/cogs/stock Drive folder.

    Path: <root> / <entity> / <year> / <yyyymm> / expenses / cogs / stock
    File: stock_{fabricante.lower()}_{yyyymm}.xlsx
    """
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id:
        raise RuntimeError("GOOGLE_DRIVE_ROOT_FOLDER_ID is not configured.")

    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")

    entity_key = FABRICANTE_ENTITY.get(fabricante)
    if not entity_key:
        raise ValueError(f"Unknown fabricante '{fabricante}'. Expected one of: {list(FABRICANTE_ENTITY)}")
    _refresh_frame_stock_month(
        database_url=database_url,
        fabricante=fabricante,
        mes_yyyymm=mes_yyyymm,
    )

    entity_name = ENTITY_ALIASES[entity_key]
    year = mes_yyyymm[:4]
    file_name = f"stock_{fabricante.lower()}_{mes_yyyymm}.xlsx"

    # Navigate Drive path: root -> entity -> year -> yyyymm -> expenses -> cogs -> stock
    client = GoogleDriveClient(settings.to_drive_config())
    folder_id = settings.drive_root_folder_id
    for part in [entity_name, year, mes_yyyymm, "expenses", "cogs", "stock"]:
        folder_id = str(client.ensure_folder(name=part, parent_id=folder_id)["id"])

    # Build xlsx bytes
    bundle = collect_stock_detail(
        fabricante=fabricante,
        mes_yyyymm=mes_yyyymm,
        database_url=database_url,
    )
    content = build_stock_detail_bytes(bundle)

    # Replace existing file (if any) and upload new version
    existing = client.list_files(parent_id=folder_id, name=file_name)
    for item in existing:
        client.trash_file(file_id=str(item["id"]))
    created = client.upload_file(
        name=file_name,
        parent_id=folder_id,
        content=content,
        mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )

    return StockDetailSyncResult(
        fabricante=fabricante,
        mes_yyyymm=mes_yyyymm,
        drive_folder_id=folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
    )


@dataclass(frozen=True)
class PaymentReconciliationSyncResult:
    company_code: str
    period_yyyymm: str
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    shopify_only_accounting: int
    shopify_only_payment: int
    shopify_amount_diff: int
    paypal_only_accounting: int
    paypal_only_payment: int
    paypal_amount_diff: int


# Maps company_code → Drive entity folder name (matches ENTITY_ALIASES / folder_structure)
_COMPANY_ENTITY: dict[str, str] = {
    "SL":  "Artesta Store, S.L",
    "LTD": "Artesta Stores (UK) Ltd",
    "INC": "Artesta Inc",
}

# Drive path under <entity>/<year>/<yyyymm>/
_RECON_FOLDER_PATH = ["income", "sales", "shopify"]


def sync_payment_reconciliation_to_drive(
    *,
    settings: AppSettings,
    company_code: str,
    period_yyyymm: str,
    drive_folder_id: str | None = None,
) -> PaymentReconciliationSyncResult:
    """Build the payment reconciliation xlsx and upload it to Drive.

    Default upload path (when drive_folder_id is not supplied):
      <root> / <entity> / <year> / <yyyymm> / income / sales / shopify
      e.g. ARTESTA - 6. Finances / Artesta Store, S.L / 2026 / 202602 / income / sales / shopify

    File name: cotejo_pagos_{company_code.lower()}_{period_yyyymm}.xlsx
    """
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("GOOGLE_DRIVE_ROOT_FOLDER_ID is not configured.")

    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")

    if company_code.upper() == "SL" and not _is_sales_period_frozen(
        database_url=database_url,
        company_code=company_code,
        period_yyyymm=period_yyyymm,
    ):
        from lector_facturas.sales_period_repair import normalize_sl_sales_period_in_database

        normalize_sl_sales_period_in_database(
            database_url=database_url,
            period_yyyymm=period_yyyymm,
        )
        from lector_facturas.pyg_snapshot_cache import clear_pyg_snapshot_cache

        clear_pyg_snapshot_cache()

    client = GoogleDriveClient(settings.to_drive_config())

    if drive_folder_id:
        target_folder_id = drive_folder_id
    else:
        # Navigate: root → entity → year → yyyymm → income → sales → shopify
        entity_name = _COMPANY_ENTITY.get(company_code.upper())
        if not entity_name:
            raise ValueError(
                f"Unknown company_code '{company_code}'. "
                f"Expected one of: {list(_COMPANY_ENTITY)}"
            )
        year = period_yyyymm[:4]
        folder_id = settings.drive_root_folder_id
        for part in [entity_name, year, period_yyyymm] + _RECON_FOLDER_PATH:
            folder_id = str(client.ensure_folder(name=part, parent_id=folder_id)["id"])
        target_folder_id = folder_id

    file_name = f"payment_reconciliation_{company_code.lower()}_{period_yyyymm}.xlsx"
    existing = client.list_files(parent_id=target_folder_id, name=file_name)
    if existing and _is_sales_period_frozen(
        database_url=database_url,
        company_code=company_code,
        period_yyyymm=period_yyyymm,
    ):
        # A closed period is a published accounting artifact. Do not replace
        # its Drive file, even when an automated job runs again.
        current = existing[0]
        return PaymentReconciliationSyncResult(
            company_code=company_code,
            period_yyyymm=period_yyyymm,
            drive_folder_id=target_folder_id,
            drive_file_id=str(current["id"]),
            drive_file_name=str(current["name"]),
            drive_file_url=str(current.get("webViewLink", "")),
            shopify_only_accounting=0,
            shopify_only_payment=0,
            shopify_amount_diff=0,
            paypal_only_accounting=0,
            paypal_only_payment=0,
            paypal_amount_diff=0,
        )

    if is_sales_period_closed(period_yyyymm):
        raise ValueError(f"Sales period {period_yyyymm} is closed; missing reconciliation cannot be regenerated")
    shopify_config = settings.to_shopify_config() if settings.shopify_ready else None
    report = build_reconciliation(
        database_url=database_url, company_code=company_code,
        period_yyyymm=period_yyyymm, shopify_config=shopify_config,
    )

    # Before trashing the existing file, read the Bank Transfer sheet to
    # preserve manually entered Pagado / Fecha cobro values, and read Comments
    # from all sheets to preserve manually entered comments.
    existing_payments: dict[str, tuple[str, str | None]] = {}
    existing_comments: dict[str, str] = {}
    if existing:
        try:
            from io import BytesIO as _BytesIO
            from openpyxl import load_workbook as _load_workbook
            existing_bytes = client.download_file_bytes(file_id=str(existing[0]["id"]))
            wb_prev = _load_workbook(_BytesIO(existing_bytes), data_only=True)

            def _is_order_row(oname: Any) -> bool:
                return bool(oname and "-" in str(oname) and len(str(oname)) > 3)

            if "Bank Transfers" in wb_prev.sheetnames or "Bank Transfer" in wb_prev.sheetnames:
                ws_bt = wb_prev["Bank Transfers"] if "Bank Transfers" in wb_prev.sheetnames else wb_prev["Bank Transfer"]
                # Rows 1-2 are title/subtitle, row 3 is column headers, data starts row 4.
                # Col A = order_name, Col J (10) = Pagado, Col K (11) = Fecha cobro, Col L (12) = Comments.
                for bt_row in ws_bt.iter_rows(min_row=4, values_only=True):
                    order_name = bt_row[0]
                    if not order_name:
                        continue
                    order_name_str = str(order_name).strip()
                    # Skip non-order rows (totals, summary lines, etc.)
                    if not (order_name_str.startswith("AS-") or order_name_str.startswith("UK-")):
                        continue
                    pagado      = str(bt_row[9]).strip()  if bt_row[9]  else "Pending"
                    fecha_cobro = str(bt_row[10]).strip() if bt_row[10] else None
                    # Backwards-compat: map old Spanish values to English
                    if pagado in ("Sí", "Si"):   pagado = "Yes"
                    if pagado == "Pendiente":     pagado = "Pending"
                    existing_payments[order_name_str] = (pagado, fecha_cobro)
                    # Preserve Comments (index 11)
                    comment_val = bt_row[11] if len(bt_row) > 11 else None
                    if comment_val:
                        existing_comments[order_name_str] = str(comment_val).strip()

            # Read Comments from Shopify Payments sheet (col index 10)
            if "Shopify Payments" in wb_prev.sheetnames:
                ws_sp = wb_prev["Shopify Payments"]
                for sp_row in ws_sp.iter_rows(min_row=1, values_only=True):
                    oname = sp_row[0] if sp_row else None
                    if not _is_order_row(oname):
                        continue
                    comment_val = sp_row[10] if len(sp_row) > 10 else None
                    if comment_val:
                        existing_comments[str(oname).strip()] = str(comment_val).strip()

            # Read Comments from PayPal sheet (col index 10)
            if "PayPal" in wb_prev.sheetnames:
                ws_pp = wb_prev["PayPal"]
                for pp_row in ws_pp.iter_rows(min_row=1, values_only=True):
                    oname = pp_row[0] if pp_row else None
                    if not _is_order_row(oname):
                        continue
                    comment_val = pp_row[10] if len(pp_row) > 10 else None
                    if comment_val:
                        existing_comments[str(oname).strip()] = str(comment_val).strip()

            # Read Comments from Chargebacks sheet (col index 12)
            if "Chargebacks" in wb_prev.sheetnames:
                ws_cb = wb_prev["Chargebacks"]
                for cb_row in ws_cb.iter_rows(min_row=1, values_only=True):
                    oname = cb_row[0] if cb_row else None
                    if not _is_order_row(oname):
                        continue
                    comment_val = cb_row[12] if len(cb_row) > 12 else None
                    if comment_val:
                        existing_comments[str(oname).strip()] = str(comment_val).strip()

        except Exception as exc:
            # Non-fatal: if reading fails we regenerate without preserved data
            print(
                f"[recon] WARNING: could not read existing Bank Transfer data: {exc}",
                flush=True,
            )

    content = build_reconciliation_workbook(
        report,
        existing_payments=existing_payments or None,
        existing_comments=existing_comments or None,
    )

    if existing and (
        is_file_read_only(existing[0]) or _audited_sales_report_unchanged(
            client.download_file_bytes(file_id=str(existing[0]["id"])), content
        )
    ):
        current = existing[0]
        return PaymentReconciliationSyncResult(
            company_code=company_code,
            period_yyyymm=period_yyyymm,
            drive_folder_id=target_folder_id,
            drive_file_id=str(current["id"]),
            drive_file_name=str(current["name"]),
            drive_file_url=str(current.get("webViewLink", "")),
            shopify_only_accounting=len(report.shopify.only_accounting),
            shopify_only_payment=len(report.shopify.only_payment),
            shopify_amount_diff=len(report.shopify.amount_diff),
            paypal_only_accounting=len(report.paypal.only_accounting),
            paypal_only_payment=len(report.paypal.only_payment),
            paypal_amount_diff=len(report.paypal.amount_diff),
        )

    created = _publish_open_report(
        client, database_url, company_code, period_yyyymm, target_folder_id, file_name, existing, content
    )

    return PaymentReconciliationSyncResult(
        company_code=company_code,
        period_yyyymm=period_yyyymm,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        shopify_only_accounting=len(report.shopify.only_accounting),
        shopify_only_payment=len(report.shopify.only_payment),
        shopify_amount_diff=len(report.shopify.amount_diff),
        paypal_only_accounting=len(report.paypal.only_accounting),
        paypal_only_payment=len(report.paypal.only_payment),
        paypal_amount_diff=len(report.paypal.amount_diff),
    )


@dataclass(frozen=True)
class GestoriaSyncResult:
    company_code: str
    period_yyyymm: str
    drive_folder_id: str
    drive_file_id: str
    drive_file_name: str
    drive_file_url: str
    n_resumen_rows: int
    n_detalle_rows: int


_GESTORIA_FOLDER_PATH = ["income", "sales", "shopify"]


def sync_gestoria_to_drive(
    *,
    settings: AppSettings,
    company_code: str,
    period_yyyymm: str,
    drive_folder_id: str | None = None,
) -> GestoriaSyncResult:
    """Build the VAT gestoría xlsx and upload to Drive.

    Default upload path (when drive_folder_id is not supplied):
      <root> / <entity> / <year> / <yyyymm> / income / sales / vat
      e.g. ARTESTA - 6. Finances / Artesta Store, S.L / 2026 / 202602 / income / sales / shopify

    File name: shopify_sales_{company_code.lower()}_{period_yyyymm}.xlsx
    """
    if not settings.google_oauth_ready:
        raise RuntimeError("Google OAuth is not configured.")
    if not settings.drive_root_folder_id and not drive_folder_id:
        raise RuntimeError("GOOGLE_DRIVE_ROOT_FOLDER_ID is not configured.")

    database_url = _database_url()
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured.")

    from lector_facturas.gestoria_workbook import collect_gestoria_data, build_gestoria_workbook
    from lector_facturas.pyg_sales_source import enabled as live_sales_enabled
    live_sales = live_sales_enabled(period_yyyymm)

    if not is_sales_period_closed(period_yyyymm):
        from lector_facturas.sales_month_close import preserve_closed_sales_year
        preserve_closed_sales_year(database_url=database_url, company=company_code.upper(), year=int(period_yyyymm[:4]))

    if not live_sales and not _is_sales_period_frozen(database_url=database_url, company_code=company_code, period_yyyymm=period_yyyymm):
        import psycopg
        from psycopg.rows import dict_row
        from lector_facturas.inc_sales_accounting import restore_paid_rever_orders

        with psycopg.connect(database_url, row_factory=dict_row) as conn:
            restore_paid_rever_orders(conn, period_yyyymm, company_code.upper())
            conn.commit()

    if not live_sales and company_code.upper() == "LTD" and not _is_sales_period_frozen(
        database_url=database_url, company_code=company_code, period_yyyymm=period_yyyymm,
    ):
        import psycopg
        from psycopg.rows import dict_row
        from lector_facturas.ltd_sales_accounting import refresh_ltd_sales_period

        with psycopg.connect(database_url, row_factory=dict_row) as conn:
            refresh_ltd_sales_period(conn, period_yyyymm)
        from lector_facturas.pyg_snapshot_cache import clear_pyg_snapshot_cache

        clear_pyg_snapshot_cache()

    if not live_sales and company_code.upper() == "INC" and not _is_sales_period_frozen(
        database_url=database_url, company_code=company_code, period_yyyymm=period_yyyymm,
    ):
        import psycopg
        from psycopg.rows import dict_row
        from lector_facturas.inc_sales_accounting import refresh_inc_sales_period

        with psycopg.connect(database_url, row_factory=dict_row) as conn:
            refresh_inc_sales_period(conn, period_yyyymm)
            conn.commit()
        from lector_facturas.pyg_snapshot_cache import clear_pyg_snapshot_cache

        clear_pyg_snapshot_cache()

    if not live_sales and company_code.upper() == "SL" and not _is_sales_period_frozen(
        database_url=database_url,
        company_code=company_code,
        period_yyyymm=period_yyyymm,
    ):
        from lector_facturas.sales_period_repair import normalize_sl_sales_period_in_database

        normalize_sl_sales_period_in_database(
            database_url=database_url,
            period_yyyymm=period_yyyymm,
        )
        from lector_facturas.pyg_snapshot_cache import clear_pyg_snapshot_cache

        clear_pyg_snapshot_cache()

    report = collect_gestoria_data(
        database_url=database_url,
        company_code=company_code,
        period_yyyymm=period_yyyymm,
    )

    client = GoogleDriveClient(settings.to_drive_config())

    if drive_folder_id:
        target_folder_id = drive_folder_id
    else:
        # Navigate: root → entity → year → yyyymm → income → sales → vat
        entity_name = _COMPANY_ENTITY.get(company_code.upper())
        if not entity_name:
            raise ValueError(
                f"Unknown company_code '{company_code}'. "
                f"Expected one of: {list(_COMPANY_ENTITY)}"
            )
        year = period_yyyymm[:4]
        folder_id = settings.drive_root_folder_id
        for part in [entity_name, year, period_yyyymm] + _GESTORIA_FOLDER_PATH:
            folder_id = str(client.ensure_folder(name=part, parent_id=folder_id)["id"])
        target_folder_id = folder_id

    file_name = f"shopify_sales_{company_code.lower()}_{period_yyyymm}.xlsx"
    existing  = client.list_files(parent_id=target_folder_id, name=file_name)
    if existing and _is_sales_period_frozen(
        database_url=database_url,
        company_code=company_code,
        period_yyyymm=period_yyyymm,
    ):
        current = existing[0]
        return GestoriaSyncResult(
            company_code=company_code,
            period_yyyymm=period_yyyymm,
            drive_folder_id=target_folder_id,
            drive_file_id=str(current["id"]),
            drive_file_name=str(current["name"]),
            drive_file_url=str(current.get("webViewLink", "")),
            n_resumen_rows=len(report.resumen_rows),
            n_detalle_rows=len(report.detalle_rows),
        )

    content = build_gestoria_workbook(report)

    if existing and (
        is_file_read_only(existing[0]) or _audited_sales_report_unchanged(
            client.download_file_bytes(file_id=str(existing[0]["id"])), content
        )
    ):
        current = existing[0]
        return GestoriaSyncResult(
            company_code=company_code,
            period_yyyymm=period_yyyymm,
            drive_folder_id=target_folder_id,
            drive_file_id=str(current["id"]),
            drive_file_name=str(current["name"]),
            drive_file_url=str(current.get("webViewLink", "")),
            n_resumen_rows=len(report.resumen_rows),
            n_detalle_rows=len(report.detalle_rows),
        )

    created = _publish_open_report(
        client, database_url, company_code, period_yyyymm, target_folder_id, file_name, existing, content
    )

    return GestoriaSyncResult(
        company_code=company_code,
        period_yyyymm=period_yyyymm,
        drive_folder_id=target_folder_id,
        drive_file_id=str(created["id"]),
        drive_file_name=str(created["name"]),
        drive_file_url=str(created.get("webViewLink", "")),
        n_resumen_rows=len(report.resumen_rows),
        n_detalle_rows=len(report.detalle_rows),
    )


def _normalize_sl_sales_year(*, database_url: str, year: int) -> None:
    """Normalize every available live SL month before a yearly PYG is read."""
    import psycopg

    from lector_facturas.sales_period_repair import normalize_sl_sales_period_in_database

    with psycopg.connect(database_url) as conn:
        periods = [
            str(row[0])
            for row in conn.execute(
                """
                SELECT RIGHT(d.tablename, 6) AS period_yyyymm
                FROM pg_tables d
                WHERE d.schemaname = 'finance'
                  AND d.tablename ~ %s
                  AND EXISTS (
                      SELECT 1
                      FROM pg_tables v
                      WHERE v.schemaname = 'shopify'
                        AND v.tablename = 'ventas_' || RIGHT(d.tablename, 6)
                  )
                ORDER BY period_yyyymm
                """,
                (rf"^informe_vat_gestorias_detalle_{year}[0-9]{{2}}$",),
            ).fetchall()
        ]

    for period in periods:
        if is_sales_period_closed(period):
            continue
        normalize_sl_sales_period_in_database(
            database_url=database_url,
            period_yyyymm=period,
        )
    from lector_facturas.pyg_snapshot_cache import clear_pyg_snapshot_cache

    clear_pyg_snapshot_cache()


def _is_sales_period_frozen(*, database_url: str, company_code: str, period_yyyymm: str) -> bool:
    if is_sales_period_closed(period_yyyymm):
        return True
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        return is_period_frozen(
            conn,
            company_code=company_code.upper(),
            period_yyyymm=period_yyyymm,
        )


def _refresh_frame_stock_month(
    *,
    database_url: str,
    fabricante: str,
    mes_yyyymm: str,
) -> None:
    import psycopg

    with psycopg.connect(database_url) as conn:
        refresh_frame_consumption_month(fabricante, mes_yyyymm, conn)
        conn.commit()


def _refresh_frame_stock_for_pyg_year(
    *,
    database_url: str,
    year: int,
    fabricantes: tuple[str, ...],
) -> None:
    """Refresh all stocked frame months that can affect the yearly PYG.

    Consumption can arrive late after a preliminary stock workbook was built.
    Refreshing here keeps the PYG from reading stale values from
    supply.frame_stock_monthly.
    """
    import psycopg

    year_prefix = f"{year}"
    with psycopg.connect(database_url) as conn:
        for fabricante in fabricantes:
            months = conn.execute(
                """
                SELECT mes_yyyymm
                FROM supply.consumo_marcos_diario
                WHERE fabricante = %s AND mes_yyyymm LIKE %s
                UNION
                SELECT to_char(purchase_date, 'YYYYMM') AS mes_yyyymm
                FROM supply.frame_purchases
                WHERE fabricante = %s AND to_char(purchase_date, 'YYYY') = %s
                ORDER BY mes_yyyymm
                """,
                (fabricante, f"{year_prefix}%", fabricante, year_prefix),
            ).fetchall()
            for row in months:
                mes_yyyymm = row["mes_yyyymm"] if isinstance(row, dict) else row[0]
                refresh_frame_consumption_month(fabricante, str(mes_yyyymm), conn)
        conn.commit()


def _database_url() -> str:
    import os

    return os.environ.get("DATABASE_URL", "").strip()


def _rebuild_payment_fee_summaries(*, database_url: str, company_codes: tuple[str, ...]) -> None:
    store = ReviewStore(database_url=database_url)
    for company_code in company_codes:
        store.rebuild_payment_fee_monthly_summary(company_code=company_code.upper())
