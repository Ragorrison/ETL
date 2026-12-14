import polars as pl
import pytest

from olist_etl.contracts import CONTRACTS
from olist_etl.extract import SchemaMismatchError, run_extract


def test_extract_writes_all_tables(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    results = run_extract(raw_dir, bronze)
    assert {r.table for r in results} == set(CONTRACTS)
    assert all(r.status == "loaded" for r in results)
    assert (bronze / "_manifest.json").exists()


def test_zip_code_keeps_leading_zero(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    customers = pl.read_parquet(bronze / "customers.parquet")
    assert "01310" in customers["customer_zip_code_prefix"].to_list()


def test_bom_header_is_handled(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    df = pl.read_parquet(bronze / "category_translation.parquet")
    assert df.columns[0] == "product_category_name"


def test_multiline_review_is_one_row(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    reviews = pl.read_parquet(bronze / "order_reviews.parquet")
    assert reviews.height == 2


def test_second_run_is_idempotent(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    second = run_extract(raw_dir, bronze)
    assert all(r.status == "skipped" for r in second)


def test_changed_file_is_reloaded(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    with (raw_dir / "olist_sellers_dataset.csv").open("a", encoding="utf-8") as fh:
        fh.write("s2,88010,florianopolis,SC\n")
    second = {r.table: r for r in run_extract(raw_dir, bronze)}
    assert second["sellers"].status == "loaded"
    assert second["sellers"].rows == 2
    assert second["customers"].status == "skipped"


def test_missing_column_fails(raw_dir, tmp_path):
    path = raw_dir / "olist_sellers_dataset.csv"
    path.write_text("seller_id,seller_city,seller_state\ns1,campinas,SP\n", encoding="utf-8")
    with pytest.raises(SchemaMismatchError):
        run_extract(raw_dir, tmp_path / "bronze")


def test_lineage_columns_present(raw_dir, tmp_path):
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    df = pl.read_parquet(bronze / "orders.parquet")
    for col in ("_batch_id", "_source_file", "_source_sha256", "_ingested_at"):
        assert col in df.columns
