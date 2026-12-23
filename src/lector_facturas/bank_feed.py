"""Read-only Drive intake. No writes to sales, treasury or accounting schemas."""
from datetime import datetime
from hashlib import sha256
import logging
from pathlib import Path
import re
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row

from .bank_formats import parse
from .google_drive import GoogleDriveClient

LOG = logging.getLogger(__name__)
MADRID = ZoneInfo("Europe/Madrid")
FOLDER = "application/vnd.google-apps.folder"


def children(client, parents, folders):
    ids = list(parents)
    for start in range(0, len(ids), 20):
        scope = " or ".join(f"'{i}' in parents" for i in ids[start:start+20])
        condition = "=" if folders else "!="
        params = dict(q=f"trashed=false and mimeType{condition}'{FOLDER}' and ({scope})",
                      fields="nextPageToken,incompleteSearch,files(id,name,parents,version,size,sha256Checksum,mimeType,webViewLink)",
                      pageSize=1000, supportsAllDrives="true", includeItemsFromAllDrives="true")
        while True:
            result = client._request_json("GET", "https://www.googleapis.com/drive/v3/files?"+urlencode(params))
            if result.get("incompleteSearch"):
                raise RuntimeError("incomplete Drive search")
            for f in result["files"]:
                yield parents[f["parents"][0]], f
            if not result.get("nextPageToken"):
                break
            params["pageToken"] = result["nextPageToken"]


def discover(client, root, through):
    from .pyg_sync import _COMPANY_ENTITY
    entities = {name: code for code, name in _COMPANY_ENTITY.items()}
    parents = {root: ()}
    for depth in range(5):
        found = {}
        for path, f in children(client, parents, True):
            name = f["name"]
            if depth == 0:
                keep = name in entities
            elif depth == 1:
                keep = re.fullmatch(r"20\d\d", name) and "2022" <= name <= through[:4]
            elif depth == 2:
                keep = re.fullmatch(path[1]+r"(0[1-9]|1[012])", name) and name <= through
            else:
                keep = name == ("statements" if depth == 3 else "bank")
            if keep:
                found[f["id"]] = (*path, name)
        if {v[0] for v in found.values()} != set(entities):
            raise RuntimeError("bank folder access incomplete")
        parents = found
    for path, f in children(client, parents, False):
        name = f["name"]
        if not name.startswith("~$") and name.lower() != "desktop.ini":
            yield entities[path[0]], path[2], "/".join((*path, name)), f


def ingest(db, client, scan, company, month, path, f):
    version = str(f["version"])
    existing = db.execute("""SELECT revision,path,status FROM bank_feed.statements
        WHERE file_id=%s ORDER BY id DESC LIMIT 1""", (f["id"],)).fetchone()
    if existing and (existing["revision"], existing["path"]) == (version, path):
        return False, existing["status"] == "review"
    name = f["name"]
    data = b""
    rows = []
    bank = account = reason = None
    status = "review"
    if int(f.get("size", 0)) > 12_000_000 or f["mimeType"].startswith("application/vnd.google-apps."):
        reason = "size_or_not_binary"
    else:
        data = client.download_file_bytes(file_id=f["id"])
        # Do not silently attach different content to a listed revision.
        if f.get("sha256Checksum"):
            unchanged = sha256(data).hexdigest() == f["sha256Checksum"]
        else:
            current = client._request_json("GET", "https://www.googleapis.com/drive/v3/files/"
                                           + f["id"] + "?fields=version&supportsAllDrives=true")
            unchanged = str(current["version"]) == version
        if len(data) != int(f["size"]) or not unchanged:
            raise RuntimeError("file changed during download")
        if "paypal" in name.lower():
            status, reason = "auxiliary", "payment_platform"
        elif company == "LTD" and name.lower().startswith("transaction-history") and name.endswith(".csv"):
            status, reason = "auxiliary", "wise_transfer_list"
        else:
            try:
                bank, account, rows = parse(name, data, company)
                status = "loaded"
            except Exception as exc:
                reason = str(exc) if type(exc) is ValueError and re.fullmatch("[a-z_]{1,30}", str(exc)) else type(exc).__name__

    save(db, scan, company, month, path, f["id"], version, f.get("webViewLink",""),
         sha256(data).hexdigest() if data else "", bank, account, rows, status, reason)
    return True, status == "review"


def save(db, scan, company, month, path, file_id, version, url, digest,
         bank, account, rows, status, reason):
    with db.transaction():
        sid = db.execute("""
            INSERT INTO bank_feed.statements (scan_id,file_id,revision,drive_url,path,sha256,company,
                folder_period,bank,account_key,source_format,status,reason,row_count)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
            (scan, file_id, version, url, path, digest, company, month, bank, account,
             Path(path).suffix.lower()[1:], status, reason, len(rows))).fetchone()["id"]
        if rows:
            with db.cursor().copy("""COPY bank_feed.statement_rows
                (statement_id,page,line,booking_date,value_date,currency,amount,balance,fee,description,reference)
                FROM STDIN""") as copy:
                for r in rows:
                    copy.write_row((sid,r.page,r.line,r.booked,r.value_date,r.currency,
                                    r.amount,r.balance,r.fee,r.description,r.reference))
    return sid


def scan_drive(db, client, root, *, force=False):
    """Dedicated autocommit connection; closing the connection releases the lock."""
    if not db.autocommit or not root:
        raise ValueError("configuration")
    if not db.execute("SELECT pg_try_advisory_lock(hashtext('bank_feed.scan')) locked").fetchone()["locked"]:
        return
    try:
        now = datetime.now(MADRID)
        if not force and db.execute("""SELECT 1 FROM bank_feed.scans
            WHERE (started_at AT TIME ZONE 'Europe/Madrid')::date=%s
              AND status IN ('ok','review') LIMIT 1""", (now.date(),)).fetchone():
            return
        db.execute("""UPDATE bank_feed.scans SET status='failed',finished_at=now(),error_code='interrupted'
                      WHERE status='running'""")
        run = db.execute("INSERT INTO bank_feed.scans DEFAULT VALUES RETURNING id").fetchone()["id"]
        count = added = issues = 0
        try:
            for company, month, path, f in discover(client, root, now.strftime("%Y%m")):
                new, issue = ingest(db, client, run, company, month, path, f)
                count += 1
                added += int(new)
                issues += int(issue)
            if not count:
                raise RuntimeError("no statements found")
            issues += db.execute("SELECT count(*) n FROM bank_feed.daily_sources WHERE NOT consistent").fetchone()["n"]
            status = "review" if issues else "ok"
        except Exception as exc:
            db.execute("""UPDATE bank_feed.scans SET finished_at=now(),status='failed',error_code=%s,
                files=%s,imported=%s,issues=%s WHERE id=%s""", (type(exc).__name__,count,added,issues,run))
            raise
        return db.execute("""UPDATE bank_feed.scans SET finished_at=now(),status=%s,files=%s,imported=%s,
                             issues=%s WHERE id=%s RETURNING id,status,files,imported,issues""",
                          (status,count,added,issues,run)).fetchone()
    finally:
        db.execute("SELECT pg_advisory_unlock(hashtext('bank_feed.scan'))")


def daily_scan(settings):
    from .pyg_sync import _database_url
    try:
        client = GoogleDriveClient(settings.to_drive_config())
        with psycopg.connect(_database_url(), autocommit=True, row_factory=dict_row, connect_timeout=10) as db:
            result = scan_drive(db, client, settings.drive_root_folder_id)
            if result:
                LOG.info("bank_feed %s", result)
    except Exception as exc:
        # Never log statement data or propagate a bank error to sales reports.
        LOG.error("bank_feed scan failed: %s", type(exc).__name__)
