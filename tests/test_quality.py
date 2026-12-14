import json

from olist_etl.extract import run_extract
from olist_etl.quality import run_quality


def _by_check(results):
    return {(r.table, r.check): r for r in results}


def test_quality_finds_known_issues(raw_dir, tmp_path):
    bronze, reports = tmp_path / "bronze", tmp_path / "reports"
    run_extract(raw_dir, bronze)
    results, path = run_quality(bronze, reports)
    checks = _by_check(results)

    # Duplicados conocidos: se reportan como advertencia, no como error.
    assert checks[("order_reviews", "pk_unica(review_id,order_id)")].severity == "ok"
    assert (
        checks[
            ("geolocation", "pk_unica(geolocation_zip_code_prefix,geolocation_lat,geolocation_lng)")
        ].severity
        == "warning"
    )

    missing_cat = checks[("products", "categoria_con_traduccion")]
    assert missing_cat.severity == "warning" and "pc_gamer" in missing_cat.detail

    # Fechas vacías (pedido cancelado) no cuentan como fechas inválidas.
    assert checks[("orders", "fecha_valida(order_approved_at)")].passed

    assert not any(r.severity == "error" for r in results)
    report = json.loads(path.read_text(encoding="utf-8"))
    assert report["row_counts"]["orders"] == 2


def test_quality_detects_orphan_fk(raw_dir, tmp_path):
    with (raw_dir / "olist_order_items_dataset.csv").open("a", encoding="utf-8") as fh:
        fh.write("o1,3,p999,s1,2017-10-06 11:07:15,5.00,1.00\n")
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    results, _ = run_quality(bronze, tmp_path / "reports")
    fk = _by_check(results)[("order_items", "fk(product_id->products.product_id)")]
    assert fk.severity == "error" and fk.failed_rows == 1


def test_quality_detects_bad_score(raw_dir, tmp_path):
    with (raw_dir / "olist_order_reviews_dataset.csv").open("a", encoding="utf-8") as fh:
        fh.write("r9,o1,7,,,2017-10-11 00:00:00,2017-10-12 03:43:48\n")
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    results, _ = run_quality(bronze, tmp_path / "reports")
    assert _by_check(results)[("order_reviews", "review_score_entre_1_y_5")].failed_rows == 1


def test_zero_installments_is_warning(raw_dir, tmp_path):
    with (raw_dir / "olist_order_payments_dataset.csv").open("a", encoding="utf-8") as fh:
        fh.write("o1,2,credit_card,0,10.00\n")
    bronze = tmp_path / "bronze"
    run_extract(raw_dir, bronze)
    results, _ = run_quality(bronze, tmp_path / "reports")
    check = _by_check(results)[("order_payments", "cuotas_minimo_1")]
    assert check.severity == "warning" and check.failed_rows == 1
