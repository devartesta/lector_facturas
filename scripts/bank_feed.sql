-- Separate from accounting freezes, the historical treasury pilot and bank matching.
CREATE SCHEMA IF NOT EXISTS bank_feed;
REVOKE ALL ON SCHEMA bank_feed FROM PUBLIC;

CREATE TABLE IF NOT EXISTS bank_feed.scans (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'running' CHECK(status IN ('running','ok','review','failed')),
    files int, imported int, issues int, error_code text
);

CREATE TABLE IF NOT EXISTS bank_feed.statements (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scan_id bigint NOT NULL REFERENCES bank_feed.scans,
    file_id text NOT NULL, revision text NOT NULL, drive_url text NOT NULL,
    path text NOT NULL, sha256 text NOT NULL,
    company text NOT NULL CHECK(company IN ('SL','LTD','INC')),
    folder_period text CHECK(folder_period ~ '^20[0-9]{2}(0[1-9]|1[012])$'),
    bank text, account_key text, source_format text NOT NULL,
    status text NOT NULL CHECK(status IN ('loaded','review','auxiliary')),
    reason text, row_count int NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(file_id,revision,path),
    CHECK ((status='loaded' AND bank IS NOT NULL AND account_key IS NOT NULL AND row_count>0)
           OR (status<>'loaded' AND row_count=0))
);

CREATE TABLE IF NOT EXISTS bank_feed.statement_rows (
    statement_id bigint NOT NULL REFERENCES bank_feed.statements,
    page int NOT NULL, line int NOT NULL,
    booking_date date NOT NULL, value_date date, currency text NOT NULL CHECK(currency ~ '^[A-Z]{3}$'),
    amount numeric(20,2) NOT NULL, balance numeric(20,2), fee numeric(20,2),
    description text NOT NULL, reference text NOT NULL,
    PRIMARY KEY(statement_id,page,line)
);

-- A revised source is never summed with its previous version, even if it now needs review.
CREATE OR REPLACE VIEW bank_feed.current_files AS
SELECT DISTINCT ON (file_id) * FROM bank_feed.statements ORDER BY file_id,id DESC;

-- Keep complete days, not one row per amount. Real equal-value transfers can occur twice.
-- When days overlap, require the shorter statement's amounts and available balances
-- to be present in the longer one. Prefer structured records on equal coverage.
CREATE OR REPLACE VIEW bank_feed.daily_sources AS
WITH raw AS (
    SELECT f.company,f.bank,f.account_key,r.currency,r.booking_date,f.id,f.source_format,f.folder_period,
           r.amount,r.balance,regexp_replace(r.reference,'^FEE-','') AS operation
    FROM bank_feed.current_files f JOIN bank_feed.statement_rows r ON f.id=r.statement_id
), wise_operations AS (
    -- Some Wise exports show the fee separately, others include it in the debit.
    -- Only match a split when the bank reference, net movement and end balance agree.
    SELECT id,currency,booking_date,operation,company,account_key,folder_period,sum(amount) net,
           CASE WHEN sum(amount)<0 THEN min(balance) ELSE max(balance) END ending
    FROM raw WHERE bank='Wise'
    GROUP BY 1,2,3,4,5,6,7
), redundant_archives AS (
    -- An annual export can use a different timezone. Keep it as evidence only if
    -- every reference, amount and ending balance is backed by a monthly export.
    SELECT a.id FROM wise_operations a
    LEFT JOIN wise_operations b ON b.folder_period IS NOT NULL AND a.operation<>''
      AND (a.company,a.account_key,a.currency,a.operation,a.net,a.ending)
         =(b.company,b.account_key,b.currency,b.operation,b.net,b.ending)
      AND abs(a.booking_date-b.booking_date)<=1
    WHERE a.folder_period IS NULL GROUP BY a.id HAVING bool_and(b.id IS NOT NULL)
), wise_days AS (
    SELECT id,currency,booking_date,
           array_agg(ROW(operation,net,ending)::text) AS operations,
           bool_and(operation<>'' AND ending IS NOT NULL) AS identified
    FROM wise_operations GROUP BY 1,2,3
), days AS (
    SELECT company,bank,account_key,currency,booking_date,f.id,source_format,
           count(*) n,count(balance) balances,
           array_agg(amount ORDER BY amount) amounts,
           array_agg(ROW(amount,balance)::text ORDER BY amount,balance) pairs
    FROM raw f
    WHERE f.id NOT IN (SELECT id FROM redundant_archives)
    GROUP BY 1,2,3,4,5,6,7
), ranked AS (
    SELECT *,row_number() OVER (PARTITION BY company,bank,account_key,currency,booking_date
         ORDER BY n DESC, balances DESC, (source_format<>'pdf') DESC, id DESC) priority
    FROM days
)
SELECT a.company,a.bank,a.account_key,a.currency,a.booking_date,a.id statement_id,
       a.n row_count, count(*) sources,
       bool_and(CASE WHEN a.bank='Wise' AND wa.identified AND wb.identified
                       AND a.balances=a.n AND b.balances=b.n
                       AND wa.operations @> wb.operations THEN true
          WHEN b.balances=b.n AND a.balances=a.n THEN
          NOT EXISTS (SELECT unnest(b.pairs) EXCEPT ALL SELECT unnest(a.pairs))
          ELSE b.amounts=a.amounts END) consistent
FROM ranked a JOIN ranked b USING(company,bank,account_key,currency,booking_date)
LEFT JOIN wise_days wa ON (wa.id,wa.currency,wa.booking_date)=(a.id,a.currency,a.booking_date)
LEFT JOIN wise_days wb ON (wb.id,wb.currency,wb.booking_date)=(b.id,b.currency,b.booking_date)
WHERE a.priority=1 GROUP BY 1,2,3,4,5,6,7;

CREATE OR REPLACE VIEW bank_feed.movements AS
SELECT d.company,d.bank,d.account_key,r.*,f.file_id,f.path,f.drive_url,f.folder_period,
       to_char(r.booking_date,'YYYYMM') booking_period
FROM bank_feed.daily_sources d
JOIN bank_feed.statement_rows r USING(statement_id,currency,booking_date)
JOIN bank_feed.statements f ON f.id=d.statement_id
WHERE d.consistent;
