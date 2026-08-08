"""
pipeline.py — ETL: shopdata.db (raw tables) -> analytics.db (dim_customers, fct_orders)
"""

import re
import sqlite3
from pathlib import Path
import pandas as pd
from prefect import flow, task, get_run_logger

SOURCE_DB = "shopdata.db"
TARGET_DB = "analytics.db"
DEFAULT_EMAIL = "unknown@domain.com"


#  EXTRACT ---

@task(retries=2, retry_delay_seconds=3)
def extract_table(db_path: str, table_name: str) -> pd.DataFrame:
    logger = get_run_logger()
    if not Path(db_path).exists():
        raise FileNotFoundError(f"Source database not found: {db_path}")
    try:
        with sqlite3.connect(db_path) as conn:
            df = pd.read_sql_query(f"SELECT * FROM {table_name}", conn)
        logger.info(f"Extracted {len(df)} rows from {table_name}")
        return df
    except Exception as exc:
        logger.error(f"Failed to extract from {table_name}: {exc}")
        raise


# TRANSFORM ---

def _clean_phone(phone) -> str | None:
    """Keep digits only, e.g. '+1 (555) 123-4567' -> '15551234567'."""
    if pd.isna(phone):
        return None
    digits = re.sub(r"\D", "", str(phone))
    return digits if digits else None


@task
def clean_customers(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    try:
        df = df.copy()
        df["signup_date"] = pd.to_datetime(df["signup_date"], errors="coerce")

        # Dedup: most recent signup_date per customer_id wins (na_position="first" prevents keeping NaT)
        before = len(df)
        df = df.sort_values("signup_date", na_position="first").drop_duplicates(subset="customer_id", keep="last")
        logger.info(f"Removed {before - len(df)} duplicate customer row(s)")

        df["phone"] = df["phone"].apply(_clean_phone)

        missing_email = df["email"].isna() | (df["email"].astype(str).str.strip() == "")
        df.loc[missing_email, "email"] = DEFAULT_EMAIL
        logger.info(f"Filled {missing_email.sum()} missing email(s)")

        df["signup_date"] = df["signup_date"].dt.strftime("%Y-%m-%d")
        return df.reset_index(drop=True)
    except Exception as exc:
        logger.error(f"Customer cleaning failed: {exc}")
        raise


@task
def clean_orders(orders_df: pd.DataFrame, rates_df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    try:
        df = orders_df.copy()

        # Drop system-error / non-positive amounts
        valid = df["total_amount"].notna() & (df["total_amount"] > 0)
        logger.info(f"Filtered out {(~valid).sum()} order(s) with total_amount <= 0 or missing")
        df = df[valid].copy()

        # Convert to USD via (currency, order_date) match; else assume already USD
        rates = rates_df.rename(columns={"date": "order_date"})[["currency", "order_date", "rate_to_usd"]]
        df = df.merge(rates, on=["currency", "order_date"], how="left")

        already_usd = df["currency"].isna() | (df["currency"] == "USD")
        has_rate = df["rate_to_usd"].notna()
        df["usd_amount"] = df["total_amount"].where(
            already_usd | ~has_rate, df["total_amount"] * df["rate_to_usd"]
        ).round(2)

        no_rate_found = (~already_usd & ~has_rate).sum()
        if no_rate_found:
            logger.warning(f"{no_rate_found} order(s) had no exchange rate for their date; assumed already USD")

        return df.drop(columns=["rate_to_usd"]).reset_index(drop=True)
    except Exception as exc:
        logger.error(f"Order cleaning failed: {exc}")
        raise


# LOAD ---

@task
def load_data(customers_df: pd.DataFrame, orders_df: pd.DataFrame, db_path: str) -> None:
    logger = get_run_logger()
    try:
        with sqlite3.connect(db_path) as conn:
            customers_df.to_sql("dim_customers", conn, if_exists="replace", index=False)
            orders_df.to_sql("fct_orders", conn, if_exists="replace", index=False)
        logger.info(f"Loaded {len(customers_df)} customers, {len(orders_df)} orders -> {db_path}")
    except Exception as exc:
        logger.error(f"Failed to write {db_path}: {exc}. Falling back to CSV.")
        customers_df.to_csv("clean_customers.csv", index=False)
        orders_df.to_csv("clean_orders.csv", index=False)
        logger.info("Wrote clean_customers.csv and clean_orders.csv")


# FLOW ---

@flow(name="shopdata-etl-pipeline", log_prints=True)
def etl_pipeline(source_db: str = SOURCE_DB, target_db: str = TARGET_DB) -> dict:
    logger = get_run_logger()

    # fixed db name
    customers_raw = extract_table(source_db, "raw_customers")
    orders_raw = extract_table(source_db, "raw_orders")
    rates_raw = extract_table(source_db, "exchange_rates")

    customers_clean = clean_customers(customers_raw)
    orders_clean = clean_orders(orders_raw, rates_raw)

    load_data(customers_clean, orders_clean, target_db)

    summary = {"customers_loaded": len(customers_clean), "orders_loaded": len(orders_clean)}
    logger.info(f"Done: {summary}")
    return summary


if __name__ == "__main__":
    etl_pipeline()