"""
test_pipeline.py — unit tests for pipeline.py's transformation logic.
Uses dummy DataFrames only, no SQLite connection needed.
"""

import pandas as pd
import pytest
from prefect.logging.loggers import disable_run_logger

from pipeline import clean_customers, clean_orders, _clean_phone


@pytest.fixture(autouse=True)
def _no_prefect_context():
    # get_run_logger() needs an active flow/task run; disable that
    # requirement so we can call task.fn(...) directly in plain pytest.
    with disable_run_logger():
        yield


CUSTOMER_COLS = ["customer_id", "full_name", "email", "phone", "signup_date"]
ORDER_COLS = ["order_id", "customer_id", "order_date", "total_amount", "currency", "status"]
RATE_COLS = ["currency", "date", "rate_to_usd"]


# -- _clean_phone 

@pytest.mark.parametrize("raw, expected", [
    ("+1 (555) 123-4567", "15551234567"),   # formatting stripped
    ("+44 20 7123 1234", "442071231234"),   # international format
    ("Ext 444", "444"),                     # letters stripped, digits kept
    ("Ext", None),                          # no digits at all -> None
    (None, None),                           # missing stays missing
])
def test_clean_phone(raw, expected):
    assert _clean_phone(raw) == expected


# -- clean_customers 

def test_clean_customers_dedup_keeps_most_recent_signup():
    df = pd.DataFrame([
        (1, "Alice", "old@x.com", "+1 (555) 123-4567", "2023-01-15"),
        (1, "Alice", "new@x.com", "15551234567", "2023-06-01"),
    ], columns=CUSTOMER_COLS)

    result = clean_customers.fn(df)

    assert len(result) == 1
    assert result.iloc[0]["email"] == "new@x.com"
    assert result.iloc[0]["signup_date"] == "2023-06-01"
    assert result.iloc[0]["phone"] == "15551234567"  


def test_clean_customers_fills_missing_email():
    df = pd.DataFrame([
        (5, "Evan", None, "5551112222", "2023-02-01"),
        (6, "Fiona", "", "5553334444", "2023-02-02"),
    ], columns=CUSTOMER_COLS)

    result = clean_customers.fn(df)

    assert (result["email"] == "unknown@domain.com").all()


# -- clean_orders 

def test_clean_orders_filters_non_positive_and_null_amounts():
    df = pd.DataFrame([
        (101, 1, "2023-05-01", 150.0, "USD", "COMPLETED"),
        (102, 2, "2023-05-01", -50.0, "USD", "SYSTEM_ERROR"),
        (103, 3, "2023-05-01", 0.0, "USD", "COMPLETED"),
        (104, 4, "2023-05-01", None, "USD", "COMPLETED"),
    ], columns=ORDER_COLS)

    result = clean_orders.fn(df, pd.DataFrame(columns=RATE_COLS))

    assert list(result["order_id"]) == [101]


@pytest.mark.parametrize("currency, rates, expected_usd", [
    ("EUR", [("EUR", "2023-05-01", 1.10)], 110.0),   # matching rate -> converted
    (None, [("EUR", "2023-05-01", 1.10)], 100.0),    # no currency -> assumed USD
    ("JPY", [("JPY", "2023-05-03", 0.0069)], 100.0),  # rate exists, but not for this date -> assumed USD
    ("USD", [("USD", "2023-05-01", 2.0)], 100.0),    # already USD -> never converted, even if a rate exists
])
def test_clean_orders_usd_conversion(currency, rates, expected_usd):
    orders = pd.DataFrame(
        [(201, 1, "2023-05-01", 100.0, currency, "COMPLETED")], columns=ORDER_COLS
    )
    rates_df = pd.DataFrame(rates, columns=RATE_COLS)

    result = clean_orders.fn(orders, rates_df)

    assert result.iloc[0]["usd_amount"] == pytest.approx(expected_usd)