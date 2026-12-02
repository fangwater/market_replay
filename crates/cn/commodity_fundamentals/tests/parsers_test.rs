use chrono::NaiveDate;
use commodity_fundamentals::{
    archive_raw_snapshot, biff8,
    sources::{eastmoney, eia, fred, usda, westmetall},
    validate_schema_name,
};
use std::io::Write;

#[test]
fn test_schema_name_validation() {
    assert!(validate_schema_name("commodity_fundamentals").is_ok());
    assert!(validate_schema_name("cf_test_1").is_ok());
    assert!(validate_schema_name("").is_err());
    assert!(validate_schema_name("1bad").is_err());
    assert!(validate_schema_name("bad-name").is_err());
    assert!(validate_schema_name("bad;DROP TABLE x").is_err());
}

#[test]
fn test_excel_serial_to_date_1900_and_1904() {
    // Matches xlrd on real EIA workbooks: 30183.0 -> 1982-08-20, 46346.0 -> 2026-11-20.
    assert_eq!(
        biff8::excel_serial_to_date(30183.0, false).unwrap(),
        NaiveDate::from_ymd_opt(1982, 8, 20).unwrap()
    );
    assert_eq!(
        biff8::excel_serial_to_date(46346.0, false).unwrap(),
        NaiveDate::from_ymd_opt(2026, 11, 20).unwrap()
    );
    assert_eq!(
        biff8::excel_serial_to_date(1.0, false).unwrap(),
        NaiveDate::from_ymd_opt(1900, 1, 1).unwrap()
    );
    assert_eq!(
        biff8::excel_serial_to_date(1.0, true).unwrap(),
        NaiveDate::from_ymd_opt(1904, 1, 2).unwrap()
    );
}

#[test]
fn test_eastmoney_parser_five_exchanges() {
    let payload = br#"{
        "success": true,
        "message": "ok",
        "result": {
            "pages": 2,
            "data": [
                {"SECURITY_CODE":"CU","TRADE_DATE":"2026-12-01 00:00:00","ON_WARRANT_NUM":41235,"ADDCHANGE":-120,"UNIT":"\u5428","TRADE_MARKET_CODE":"069001005"},
                {"SECURITY_CODE":"sc","TRADE_DATE":"2026-12-01 00:00:00","ON_WARRANT_NUM":5200000,"ADDCHANGE":0,"UNIT":"\u6876","TRADE_MARKET_CODE":"069001016"},
                {"SECURITY_CODE":"lc","TRADE_DATE":"2026-12-01 00:00:00","ON_WARRANT_NUM":34500,"ADDCHANGE":850,"UNIT":"\u624b","TRADE_MARKET_CODE":"069001021"},
                {"SECURITY_CODE":"V","TRADE_DATE":"2026-12-01 00:00:00","ON_WARRANT_NUM":89389,"ADDCHANGE":-156,"UNIT":"\u624b","TRADE_MARKET_CODE":"069001007"},
                {"SECURITY_CODE":"MA","TRADE_DATE":"2026-12-01 00:00:00","ON_WARRANT_NUM":11200,"ADDCHANGE":300,"UNIT":"\u5f20","TRADE_MARKET_CODE":"069001008"},
                {"SECURITY_CODE":"UNKNOWN","TRADE_DATE":"2026-12-01 00:00:00","ON_WARRANT_NUM":10,"ADDCHANGE":0,"UNIT":"t","TRADE_MARKET_CODE":"999999999"}
            ]
        }
    }"#;
    let (pages, rows) = eastmoney::parse_page_json(payload).unwrap();
    assert_eq!(pages, 2);
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0].exchange, "XSGE");
    assert_eq!(rows[0].product, "CU");
    assert_eq!(
        rows[0].effective_cn_day,
        NaiveDate::from_ymd_opt(2026, 12, 2).unwrap()
    );
    assert_eq!(rows[1].exchange, "XSIE");
    assert_eq!(rows[1].product, "SC");
    assert_eq!(rows[1].raw_security_code, "sc");
    assert_eq!(rows[2].exchange, "XGFE");
    assert_eq!(rows[2].product, "LC");
    assert_eq!(rows[2].raw_security_code, "lc");
    assert_eq!(rows[3].exchange, "XDCE");
    assert_eq!(rows[4].exchange, "XZCE");
}

#[test]
fn test_westmetall_html_parser_without_closing_tr() {
    let html = r#"
    <table>
    <thead><tr class="shaded"><th>date</th><th>LME Copper Cash-Settlement</th><th>LME Copper 3-month</th><th>LME Copper stock</th></tr></thead>
    <tr>
    <td >01. December 2026</td>
    <td >12,292.00</td>
    <td >12,310.00</td>
    <td class="last">352,275</td>
    <tr>
    <td >30. November 2026</td>
    <td >12,177.00</td>
    <td >12,173.00</td>
    <td class="last">-</td>
    </table>
    "#;
    let rows = westmetall::parse_html_table(westmetall::LME_METALS[0], html).unwrap();
    // Day 1 emits 4 series (CASH, 3M, STOCK, SPREAD); Day 2 has `-` stock -> 3 series.
    assert_eq!(rows.len(), 7);
    let spread_dec1 = rows
        .iter()
        .find(|r| {
            r.series_id == "LME_CU_CASH_3M_SPREAD"
                && r.obs_date == NaiveDate::from_ymd_opt(2026, 12, 1).unwrap()
        })
        .unwrap();
    assert!((spread_dec1.value - (-18.0)).abs() < 1e-9);
    assert_eq!(
        spread_dec1.effective_cn_day,
        NaiveDate::from_ymd_opt(2026, 12, 2).unwrap()
    );
    let spread_nov30 = rows
        .iter()
        .find(|r| {
            r.series_id == "LME_CU_CASH_3M_SPREAD"
                && r.obs_date == NaiveDate::from_ymd_opt(2026, 11, 30).unwrap()
        })
        .unwrap();
    assert!((spread_nov30.value - 4.0).abs() < 1e-9);
}

#[test]
fn test_fred_csv_parser() {
    let csv = b"observation_date,DFII10\n2017-12-29,0.44\n2026-11-26,.\n2026-11-27,1.98\n";
    let rows = fred::parse_fred_csv(
        fred::FRED_SERIES[0],
        csv,
        NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].obs_date,
        NaiveDate::from_ymd_opt(2026, 11, 27).unwrap()
    );
    assert_eq!(
        rows[0].effective_cn_day,
        NaiveDate::from_ymd_opt(2026, 11, 29).unwrap()
    );
    assert!((rows[0].value - 1.98).abs() < 1e-9);
}

#[test]
fn test_eia_scheduled_release_utc() {
    // 2026-11-20 (Fri) -> Wed 2026-11-25 10:30 EST (UTC-5) = 2026-11-25T15:30:00Z.
    let rel = eia::scheduled_release_utc(NaiveDate::from_ymd_opt(2026, 11, 20).unwrap()).unwrap();
    assert_eq!(rel.to_rfc3339(), "2026-11-25T15:30:00+00:00");
    // Summer DST: 2026-07-17 (Fri) -> Wed 2026-07-22 10:30 EDT (UTC-4) = 2026-07-22T14:30:00Z.
    let rel_dst =
        eia::scheduled_release_utc(NaiveDate::from_ymd_opt(2026, 7, 17).unwrap()).unwrap();
    assert_eq!(rel_dst.to_rfc3339(), "2026-07-22T14:30:00+00:00");
}

#[test]
fn test_usda_zip_parser_filters_and_tags() {
    let csv_body = "\
Commodity_Code,Commodity_Description,Country_Code,Country_Name,Market_Year,Calendar_Year,Month,Attribute_ID,Attribute_Description,Unit_ID,Unit_Description,Value\n\
2222000,\"Oilseed, Soybean\",US,\"United States\",2025,2026,11,176,\"Ending Stocks\",08,\"(1000 MT)\",9500.0000\n\
2222000,\"Oilseed, Soybean\",AF,\"Afghanistan\",2025,2026,11,176,\"Ending Stocks\",08,\"(1000 MT)\",10.0000\n\
4243000,\"Oil, Palm\",MY,\"Malaysia\",2025,2026,11,028,\"Production\",08,\"(1000 MT)\",19500.0000\n\
4243000,\"Oil, Palm\",MY,\"Malaysia\",2010,2011,05,028,\"Production\",08,\"(1000 MT)\",18000.0000\n";

    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zw = zip::ZipWriter::new(&mut buf);
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        zw.start_file("psd_oilseeds.csv", opts).unwrap();
        zw.write_all(csv_body.as_bytes()).unwrap();
        zw.finish().unwrap();
    }
    let (rows, catalog) = usda::parse_usda_zip(buf.get_ref(), 2015).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(catalog.len(), 2);
    assert_eq!(rows[0].series_id, "USDA_SOYBEAN_US_ENDING_STOCKS");
    assert_eq!(rows[0].period_key, "MY2025");
    assert_eq!(rows[0].pit_grade, "revised_bulk");
    assert_eq!(rows[1].series_id, "USDA_PALMOIL_MY_PRODUCTION");
    assert_eq!(rows[1].value, 19500.0);
}

#[test]
fn test_archive_raw_snapshot_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let now = chrono::Utc::now();
    let (sha1, p1) =
        archive_raw_snapshot(dir.path(), "fred", "DFII10", "csv", now, b"hello").unwrap();
    let (sha2, p2) =
        archive_raw_snapshot(dir.path(), "fred", "DFII10", "csv", now, b"hello").unwrap();
    assert_eq!(sha1, sha2);
    assert_eq!(p1, p2);
    assert_eq!(std::fs::read(&p1).unwrap(), b"hello");
}

#[test]
fn test_real_cached_eia_xls_matches_xlrd_if_present() {
    let base = std::path::Path::new(
        "/mnt/nvme-raid0-28t/fanghaizhou/ima_agent_extra/data/fundamental_research/l2_feeds/raw_eia",
    );
    if !base.is_dir() {
        return;
    }
    // Reference values verified via xlrd: (filename, expected_first_date, first_val, last_date, last_val, min_rows)
    let checks = [
        (
            "WCESTUS1w.xls",
            "1982-08-20",
            338764.0,
            "2026-11-20",
            418906.0,
            2300usize,
        ),
        (
            "WCRFPUS2w.xls",
            "1983-01-07",
            8634.0,
            "2026-11-20",
            14065.0,
            2280,
        ),
        (
            "WCSSTUS1w.xls",
            "1982-08-20",
            270455.0,
            "2026-11-20",
            273465.0,
            2300,
        ),
        (
            "WDISTUS1w.xls",
            "1982-08-20",
            149415.0,
            "2026-11-20",
            105616.0,
            2300,
        ),
        (
            "WGTSTUS1w.xls",
            "1990-01-05",
            210982.0,
            "2026-11-20",
            217682.0,
            1920,
        ),
        (
            "WPULEUS3w.xls",
            "1990-11-02",
            84.0,
            "2026-11-20",
            97.5,
            1880,
        ),
    ];
    for (fname, d0, v0, dn, vn, min_rows) in checks {
        let p = base.join(fname);
        if !p.is_file() {
            continue;
        }
        let bytes = std::fs::read(&p).unwrap();
        let pts = biff8::parse_eia_xls(&bytes).unwrap();
        assert!(
            pts.len() >= min_rows,
            "{fname}: got {} rows, expected >= {min_rows}",
            pts.len()
        );
        let first = pts.first().unwrap();
        let last = pts.last().unwrap();
        assert_eq!(first.obs_date.to_string(), d0, "{fname} first date");
        assert!((first.value - v0).abs() < 1e-6, "{fname} first val");
        assert_eq!(last.obs_date.to_string(), dn, "{fname} last date");
        assert!((last.value - vn).abs() < 1e-6, "{fname} last val");
    }
}

#[tokio::test]
async fn test_pg_bitemporal_observations_and_warrants_idempotency() {
    use commodity_fundamentals::{
        compute_observation_hash, compute_warrant_hash, ensure_schema, sync_observations_to_db,
        sync_warrants_to_db, ObservationRow, SyncRunMeta, WarrantRow, DEFAULT_DATABASE_URL,
    };
    use sqlx::{postgres::PgPoolOptions, AssertSqlSafe, Row};

    let Ok(pool) = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect(DEFAULT_DATABASE_URL)
        .await
    else {
        return;
    };

    let schema = format!("cf_unit_test_{}", std::process::id());
    ensure_schema(&pool, &schema).await.unwrap();

    let t1 = chrono::Utc::now();
    let obs_date = NaiveDate::from_ymd_opt(2026, 11, 20).unwrap();
    let row_v1 = ObservationRow {
        source: "fred".to_string(),
        series_id: "DFII10".to_string(),
        obs_date,
        period_key: String::new(),
        value: 1.95,
        value_text: "1.95".to_string(),
        unit: "percent".to_string(),
        pit_grade: "strict_pit".to_string(),
        release_utc: None,
        effective_cn_day: NaiveDate::from_ymd_opt(2026, 11, 22).unwrap(),
        payload_json: None,
        vintage_hash: compute_observation_hash("1.95", "percent", None, None),
    };
    let meta = SyncRunMeta {
        source: "fred".to_string(),
        dataset_key: "DFII10".to_string(),
        source_url: "test://fred".to_string(),
        source_modified_utc: None,
        raw_sha256: "abc".to_string(),
        raw_path: "/tmp/test".to_string(),
        status: "ok".to_string(),
        notes: None,
    };

    // 1. First insert.
    let c1 = sync_observations_to_db(&pool, &schema, std::slice::from_ref(&row_v1), &meta, t1)
        .await
        .unwrap();
    assert_eq!((c1.inserted, c1.modified, c1.unchanged), (1, 0, 0));

    // 2. Identical replay -> 0 inserted, 0 modified, 1 unchanged.
    let t2 = t1 + chrono::Duration::seconds(5);
    let c2 = sync_observations_to_db(&pool, &schema, std::slice::from_ref(&row_v1), &meta, t2)
        .await
        .unwrap();
    assert_eq!((c2.inserted, c2.modified, c2.unchanged), (0, 0, 1));

    // 3. Upstream revision -> preserves v1 (is_latest=false) and inserts v2 (is_latest=true).
    let mut row_v2 = row_v1.clone();
    row_v2.value = 1.97;
    row_v2.value_text = "1.97".to_string();
    row_v2.vintage_hash = compute_observation_hash("1.97", "percent", None, None);
    let t3 = t2 + chrono::Duration::seconds(5);
    let c3 = sync_observations_to_db(&pool, &schema, &[row_v2], &meta, t3)
        .await
        .unwrap();
    assert_eq!((c3.inserted, c3.modified, c3.unchanged), (0, 1, 0));

    let total_rows: i64 = sqlx::query(AssertSqlSafe(format!(
        "SELECT count(*) FROM {schema}.observations"
    )))
    .fetch_one(&pool)
    .await
    .unwrap()
    .get(0);
    let latest_rows: i64 = sqlx::query(AssertSqlSafe(format!(
        "SELECT count(*) FROM {schema}.observations WHERE is_latest"
    )))
    .fetch_one(&pool)
    .await
    .unwrap()
    .get(0);
    assert_eq!(total_rows, 2);
    assert_eq!(latest_rows, 1);

    // 4. Warrant idempotency test.
    let w1 = WarrantRow {
        exchange: "XSGE".to_string(),
        product: "CU".to_string(),
        raw_security_code: "CU".to_string(),
        trade_date: obs_date,
        source: "eastmoney_warrant".to_string(),
        warrant_qty: 41000.0,
        warrant_qty_text: "41000".to_string(),
        daily_change: Some(-100.0),
        daily_change_text: Some("-100".to_string()),
        unit: "吨".to_string(),
        market_code: Some("069001005".to_string()),
        effective_cn_day: NaiveDate::from_ymd_opt(2026, 11, 21).unwrap(),
        record_hash: compute_warrant_hash("41000", Some("-100"), "吨", "CU", Some("069001005")),
    };
    let w_meta = SyncRunMeta {
        source: "eastmoney_warrant".to_string(),
        dataset_key: "all_pages".to_string(),
        source_url: "test://eastmoney".to_string(),
        source_modified_utc: None,
        raw_sha256: "def".to_string(),
        raw_path: "/tmp/test_w".to_string(),
        status: "ok".to_string(),
        notes: None,
    };
    let wc1 = sync_warrants_to_db(&pool, &schema, std::slice::from_ref(&w1), &w_meta, t1)
        .await
        .unwrap();
    let wc2 = sync_warrants_to_db(&pool, &schema, std::slice::from_ref(&w1), &w_meta, t2)
        .await
        .unwrap();
    assert_eq!((wc1.inserted, wc1.unchanged), (1, 0));
    assert_eq!((wc2.inserted, wc2.unchanged), (0, 1));

    // Clean up isolated test schema.
    sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await
        .unwrap();
}
