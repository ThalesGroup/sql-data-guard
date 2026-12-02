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


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT t.n AS n FROM UNNEST(sequence(1, 3)) AS t(n)",
        "SELECT t.n * 1 AS n FROM UNNEST(sequence(1, 3)) AS t(n)",
        "SELECT count(*) AS n FROM UNNEST(ARRAY['eu.org']) AS t(sfx) WHERE t.sfx <> 'x'",
        "WITH ps (sfx) AS (SELECT * FROM UNNEST(ARRAY['a']) AS t(x)) SELECT sfx FROM ps",
    ],
)
def test_unnest_as_the_only_source(sql):
    result = verify_sql(sql, CONFIG, "athena")
    assert result["errors"] == [] and result["fixed"] is None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT t.n FROM UNNEST(ARRAY[secret]) AS t(n)",
        "SELECT t.other FROM UNNEST(ARRAY[1]) AS t(n)",
        "SELECT secret FROM UNNEST(ARRAY[1]) AS t(n)",
    ],
)
def test_unnest_does_not_authorize_other_columns(sql):
    assert not verify_sql(sql, CONFIG, "athena")["allowed"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT t.n FROM tr_certs.cert_feed c CROSS JOIN UNNEST(ARRAY[c.secret]) AS t(n)",
        "SELECT t.n FROM tr_certs.cert_feed c CROSS JOIN UNNEST(ARRAY[secret]) AS t(n)",
    ],
)
def test_columns_inside_unnest_arguments_are_checked(sql):
    assert not verify_sql(sql, CONFIG, "athena")["allowed"]


def test_allowed_column_inside_unnest_argument():
    sql = "SELECT t.n FROM tr_certs.cert_feed c CROSS JOIN UNNEST(ARRAY[c.id]) AS t(n)"
    assert verify_sql(sql, CONFIG, "athena")["allowed"]
