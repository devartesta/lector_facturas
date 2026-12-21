-- One receipt per company and month, independent of the immutable close.
CREATE TABLE IF NOT EXISTS finance.sales_export_receipts (
    company_code text NOT NULL CHECK (company_code IN ('SL','LTD','INC')),
    period_yyyymm text NOT NULL,
    source_hash text NOT NULL,
    drive_folder_id text NOT NULL,
    drive_file_id text NOT NULL,
    drive_file_name text NOT NULL,
    drive_file_url text NOT NULL,
    n_resumen_rows integer NOT NULL,
    n_detalle_rows integer NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (company_code,period_yyyymm),
    FOREIGN KEY (company_code,period_yyyymm)
        REFERENCES finance.sales_period_freezes (company_code,period_yyyymm)
);
