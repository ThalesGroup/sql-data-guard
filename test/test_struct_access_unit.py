import pytest

from sql_data_guard import verify_sql

CONFIG = {
    "tables": [
        {"table_name": "cert_feed", "database_name": "tr_certs", "columns": ["id", "dns"]}
    ]
}


@pytest.mark.parametrize("dialect", ["athena", "trino"])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT dns.provider FROM tr_certs.cert_feed",
        "SELECT l.dns.provider FROM tr_certs.cert_feed l",
        "SELECT l.dns.provider FROM tr_certs.cert_feed l WHERE l.dns.zone = 'a'",
        "SELECT tr_certs.cert_feed.dns.a.b FROM tr_certs.cert_feed",
        "SELECT tr_certs.cert_feed.id FROM tr_certs.cert_feed",
        "WITH c AS (SELECT l.dns.p AS p FROM tr_certs.cert_feed l) SELECT p FROM c",
    ],
)
def test_struct_fields_of_an_allowed_column_pass(sql, dialect):
    result = verify_sql(sql, CONFIG, dialect)
    assert result["errors"] == [] and result["fixed"] is None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT l.secret.provider FROM tr_certs.cert_feed l",
        "SELECT secret.provider FROM tr_certs.cert_feed",
        "SELECT x.dns.provider FROM tr_certs.cert_feed l",
        "SELECT id FROM tr_certs.cert_feed l WHERE l.secret.zone = 'a'",
    ],
)
def test_struct_fields_of_a_disallowed_column_are_rejected(sql):
    assert not verify_sql(sql, CONFIG, "athena")["allowed"]
