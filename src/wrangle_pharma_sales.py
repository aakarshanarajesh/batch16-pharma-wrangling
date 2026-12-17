
# ============================================================
# Script Name : wrangle_pharma_sales.py
# Objective   : Multi-Source Pharma Data Wrangling
# Created By  : Aakarshana R
# Created Date: 17-12-2026
# Modified By : NA
# Modified Date: NA
# Batch       : 16
# Task        : Python Task 3
# ============================================================

# PSEUDOCODE
# 1. Import required libraries and read configuration.
# 2. Initialize timestamped logging and database connection.
# 3. Create the three target database tables.
# 4. Read and standardize all three CSV datasets.
# 5. Remove duplicates and quarantine invalid orders.
# 6. Merge pricing master and field sales adjustments.
# 7. Apply overrides, standardize dates and exclude cancelled orders.
# 8. Apply rebate caps, calculate revenue and classify revenue tiers.
# 9. Generate territory-wise performance summary.
# 10. Truncate and reload tables, log results and release resources.


# ============================================================
# IMPORT REQUIRED LIBRARIES
# ============================================================

import configparser
import logging
import sys

import pandas as pd
import numpy as np

from pathlib import Path
from datetime import datetime
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ============================================================
# PART A: CONFIGURATION, LOGGING AND SCHEMA SETUP
# ============================================================

# Identify project root directory

base_dir = Path(__file__).resolve().parent.parent

config_path = base_dir / "config" / "settings.ini"


# Read configuration file

config = configparser.ConfigParser(interpolation=None)

if not config.read(config_path):
    raise FileNotFoundError(
        "Configuration file settings.ini not found"
    )


# Extract database credentials

host = config["database"]["host"]
port = config["database"]["port"]
dbname = config["database"]["dbname"]
user = config["database"]["user"]
password = config["database"]["password"]


# Extract operational paths

incoming_dir = (
    base_dir / config["paths"]["incoming_dir"]
)

sql_init_file = (
    base_dir / config["paths"]["sql_init_file"]
)

log_file = (
    base_dir / config["paths"]["log_file"]
)


# Extract business rules

max_allowed_rebate_pct = config.getfloat(
    "business_rules",
    "max_allowed_rebate_pct"
)

cold_chain_surcharge_per_vial = config.getfloat(
    "business_rules",
    "cold_chain_surcharge_per_vial"
)

platinum_order_threshold = config.getfloat(
    "business_rules",
    "platinum_order_threshold"
)

gold_order_threshold = config.getfloat(
    "business_rules",
    "gold_order_threshold"
)


# Create required directories

incoming_dir.mkdir(
    parents=True,
    exist_ok=True
)

log_file.parent.mkdir(
    parents=True,
    exist_ok=True
)


# Generate timestamped log filename
# Format: project_folder_name_timestamp.log

timestamp = datetime.now().strftime(
    "%Y%m%d_%H%M%S"
)

project_folder_name = base_dir.name

timestamped_log = log_file.parent / (
    f"{project_folder_name}_{timestamp}.log"
)


# Configure logging

logging.basicConfig(
    level=logging.INFO,
    format=(
    f"{project_folder_name} | "
    "%(asctime)s | %(levelname)s | %(message)s"
),
    handlers=[
        logging.FileHandler(
            log_file,
            encoding="utf-8"
        ),
        logging.FileHandler(
            timestamped_log,
            encoding="utf-8"
        ),
        logging.StreamHandler(sys.stdout)
    ]
)

logging.info("=" * 70)

logging.info(
    "PHARMA DATA WRANGLING PIPELINE STARTED"
)

logging.info("=" * 70)

logging.info(
    "Configuration loaded successfully"
)

logging.info(
    "Project folder: %s",
    project_folder_name
)

logging.info(
    "Execution log file: %s",
    timestamped_log.name
)

logging.info(
    "Maximum allowed rebate: %.2f%%",
    max_allowed_rebate_pct
)

logging.info(
    "Cold-chain surcharge per vial: %.2f",
    cold_chain_surcharge_per_vial
)

logging.info(
    "Platinum threshold: %.2f",
    platinum_order_threshold
)

logging.info(
    "Gold threshold: %.2f",
    gold_order_threshold
)


# Construct database connection URL

db_url = URL.create(
    drivername="postgresql+psycopg2",
    username=user,
    password=password,
    host=host,
    port=int(port),
    database=dbname
)


# Establish database connection

try:

    engine = create_engine(db_url)

    with engine.connect() as conn:

        logging.info(
            "PostgreSQL connection established successfully"
        )

except Exception:

    logging.exception(
        "Database connection failed"
    )

    sys.exit(1)


# Initialize database schema

try:

    sql_script = sql_init_file.read_text(
        encoding="utf-8"
    )

    with engine.begin() as conn:

        conn.exec_driver_sql(sql_script)

    logging.info(
        "All three database tables initialized successfully"
    )

except Exception:

    logging.exception(
        "Database schema initialization failed"
    )

    engine.dispose()

    sys.exit(1)


# ============================================================
# PART B: STANDARDIZATION, DEDUPLICATION AND QUARANTINE
# ============================================================

def read_input_files():

    erp_df = pd.read_csv(
        incoming_dir / "erp_pharmacy_orders.csv",
        dtype="string"
    )

    adjustments_df = pd.read_csv(
        incoming_dir / "field_sales_adjustments.csv",
        dtype="string"
    )

    pricing_df = pd.read_csv(
        incoming_dir / "drug_pricing_master.csv",
        dtype="string"
    )

    logging.info(
        "ERP records read: %d",
        len(erp_df)
    )

    logging.info(
        "Field adjustment records read: %d",
        len(adjustments_df)
    )

    logging.info(
        "Drug pricing records read: %d",
        len(pricing_df)
    )

    return erp_df, adjustments_df, pricing_df


# Standardize text columns

def standardize_text(df, uppercase_columns):

    df = df.copy()

    for column in df.columns:

        df[column] = (
            df[column]
            .astype("string")
            .str.strip()
        )

        df[column] = df[column].replace(
            "",
            np.nan
        )

    for column in uppercase_columns:

        if column in df.columns:

            df[column] = (
                df[column].str.upper()
            )

    return df


# Deduplicate and quarantine invalid orders

def standardize_and_quarantine(
    erp_df,
    adjustments_df,
    pricing_df
):

    erp_df = standardize_text(
        erp_df,
        [
            "order_id",
            "hcp_id",
            "hcp_name",
            "territory",
            "drug_code",
            "erp_status"
        ]
    )

    adjustments_df = standardize_text(
        adjustments_df,
        [
            "order_id",
            "override_status"
        ]
    )

    pricing_df = standardize_text(
        pricing_df,
        ["drug_code"]
    )

    logging.info(
        "String standardization completed"
    )


    # Remove duplicate ERP orders

    original_count = len(erp_df)

    erp_df = erp_df.drop_duplicates(
        subset=["order_id"],
        keep="last"
    ).copy()

    logging.info(
        "Duplicate ERP orders removed: %d",
        original_count - len(erp_df)
    )

    logging.info(
        "Unique ERP orders remaining: %d",
        len(erp_df)
    )


    # Remove duplicate field adjustments

    adjustments_df = (
        adjustments_df.drop_duplicates(
            subset=["order_id"],
            keep="last"
        ).copy()
    )


    # Convert quantity into numeric values

    numeric_qty = pd.to_numeric(
        erp_df["vials_qty"],
        errors="coerce"
    )


    # Rule 1: Missing HCP ID

    missing_hcp = erp_df["hcp_id"].isna()


    # Rule 2: Non-positive or missing quantity

    invalid_qty = (
        numeric_qty.isna()
        | numeric_qty.le(0).fillna(False)
    )


    # Rule 3: Unknown or missing drug code

    unknown_drug = ~erp_df["drug_code"].isin(
        pricing_df["drug_code"].dropna()
    )


    # Apply rejection rules in priority order

    erp_df["rejection_reason"] = np.select(
        [
            missing_hcp.to_numpy(dtype=bool),
            invalid_qty.to_numpy(dtype=bool),
            unknown_drug.to_numpy(dtype=bool)
        ],
        [
            "Missing mandatory HCP ID",
            "Invalid non-positive vial quantity",
            "Unknown or missing drug code"
        ],
        default=""
    )


    # Separate invalid and valid records

    invalid_mask = (
        erp_df["rejection_reason"] != ""
    )

    quarantine_df = erp_df.loc[
        invalid_mask,
        [
            "order_id",
            "hcp_id",
            "drug_code",
            "vials_qty",
            "rejection_reason"
        ]
    ].copy()


    # Match quarantine table schema

    quarantine_df = quarantine_df.rename(
        columns={
            "order_id": "raw_order_id",
            "hcp_id": "raw_hcp_id",
            "drug_code": "raw_drug_code",
            "vials_qty": "raw_vials_qty"
        }
    )

    quarantine_df = quarantine_df.sort_values(
        "raw_order_id"
    ).reset_index(drop=True)


    # Retain valid records

    valid_df = erp_df.loc[
        ~invalid_mask
    ].copy()

    valid_df = valid_df.drop(
        columns=["rejection_reason"]
    )

    valid_df["vials_qty"] = pd.to_numeric(
        valid_df["vials_qty"],
        errors="raise"
    ).astype(int)


    # Log quarantine results

    logging.info(
        "Orders quarantined: %d",
        len(quarantine_df)
    )

    logging.info(
        "Valid orders remaining: %d",
        len(valid_df)
    )

    logging.info(
        "Quarantine details:\n%s",
        quarantine_df.to_string(index=False)
    )

    return (
        valid_df,
        quarantine_df,
        adjustments_df,
        pricing_df
    )


# ============================================================
# PART C: MULTI-SOURCE ENRICHMENT AND BUSINESS RULES
# ============================================================

def enrich_and_transform(
    valid_df,
    adjustments_df,
    pricing_df
):

    # Convert master pricing into numeric values

    pricing_df["wac_unit_price"] = pd.to_numeric(
        pricing_df["wac_unit_price"],
        errors="raise"
    ).astype(float)


    # Convert cold-chain indicator into Boolean

    pricing_df["requires_cold_chain"] = (
        pricing_df["requires_cold_chain"]
        .str.upper()
        .map({
            "TRUE": True,
            "FALSE": False
        })
    )

    if pricing_df["requires_cold_chain"].isna().any():

        raise ValueError(
            "Invalid cold-chain indicator in pricing master"
        )

    pricing_df["requires_cold_chain"] = (
        pricing_df["requires_cold_chain"]
        .astype(bool)
    )


    # LEFT JOIN with drug pricing master

    enriched_df = pd.merge(
        valid_df,
        pricing_df,
        on="drug_code",
        how="left",
        validate="many_to_one"
    )

    logging.info(
        "Drug pricing master joined successfully"
    )


    # Identify orphan field adjustments

    orphan_adjustments = adjustments_df.loc[
        ~adjustments_df["order_id"].isin(
            valid_df["order_id"]
        )
    ]

    logging.info(
        "Unmatched field adjustments excluded: %d",
        len(orphan_adjustments)
    )


    # LEFT JOIN with field sales adjustments

    enriched_df = pd.merge(
        enriched_df,
        adjustments_df,
        on="order_id",
        how="left",
        validate="many_to_one"
    )

    logging.info(
        "Field sales adjustments joined successfully"
    )


    # Resolve effective order status

    enriched_df["order_status"] = (
        enriched_df["override_status"]
        .combine_first(
            enriched_df["erp_status"]
        )
    )


    # Exclude cancelled orders

    before_filter = len(enriched_df)

    enriched_df = enriched_df.loc[
        enriched_df["order_status"] != "CANCELLED"
    ].copy()

    logging.info(
        "Cancelled orders excluded: %d",
        before_filter - len(enriched_df)
    )

    logging.info(
        "Final billable orders: %d",
        len(enriched_df)
    )


    # Standardize mixed date formats

    enriched_df["order_date"] = pd.to_datetime(
        enriched_df["order_date"],
        format="mixed",
        dayfirst=True,
        errors="raise"
    ).dt.date


    # Convert rebate columns into numeric values

    enriched_df["erp_rebate_pct"] = pd.to_numeric(
        enriched_df["erp_rebate_pct"],
        errors="coerce"
    )

    enriched_df["override_rebate_pct"] = pd.to_numeric(
        enriched_df["override_rebate_pct"],
        errors="coerce"
    )


    # Apply rebate override priority

    base_rebate = (
        enriched_df["override_rebate_pct"]
        .combine_first(
            enriched_df["erp_rebate_pct"]
        )
        .fillna(0.0)
        .astype(float)
    )


    # Apply maximum allowed rebate

    enriched_df["applied_rebate_pct"] = (
        np.minimum(
            base_rebate,
            max_allowed_rebate_pct
        )
    ).round(2)

    logging.info(
        "Orders with rebate capped: %d",
        int(
            (
                base_rebate > max_allowed_rebate_pct
            ).sum()
        )
    )


    # Calculate gross revenue

    enriched_df["gross_amount"] = (
        enriched_df["vials_qty"]
        * enriched_df["wac_unit_price"]
    ).round(2)


    # Calculate rebate deduction

    enriched_df["rebate_amount"] = (
        enriched_df["gross_amount"]
        * enriched_df["applied_rebate_pct"]
        / 100.0
    ).round(2)


    # Calculate cold-chain handling fee

    enriched_df["cold_chain_fee"] = np.where(
        enriched_df["requires_cold_chain"],
        (
            enriched_df["vials_qty"]
            * cold_chain_surcharge_per_vial
        ),
        0.0
    ).round(2)


    # Calculate final net revenue

    enriched_df["final_net_revenue"] = (
        enriched_df["gross_amount"]
        - enriched_df["rebate_amount"]
        + enriched_df["cold_chain_fee"]
    ).round(2)


    # Classify revenue tiers

    enriched_df["revenue_tier"] = np.select(
        [
            (
                enriched_df["final_net_revenue"]
                >= platinum_order_threshold
            ),
            (
                enriched_df["final_net_revenue"]
                >= gold_order_threshold
            )
        ],
        [
            "PLATINUM",
            "GOLD"
        ],
        default="STANDARD"
    )


    # Select final target table columns

    final_df = enriched_df[
        [
            "order_id",
            "hcp_id",
            "hcp_name",
            "territory",
            "drug_code",
            "brand_name",
            "therapeutic_area",
            "requires_cold_chain",
            "vials_qty",
            "wac_unit_price",
            "applied_rebate_pct",
            "gross_amount",
            "rebate_amount",
            "cold_chain_fee",
            "final_net_revenue",
            "order_date",
            "order_status",
            "revenue_tier"
        ]
    ].copy()

    final_df = final_df.sort_values(
        "order_id"
    ).reset_index(drop=True)

    if final_df.isna().any().any():

        raise ValueError(
            "Missing mandatory values in final sales data"
        )

    logging.info(
        "Business rule transformations completed"
    )

    logging.info(
        "Final sales records:\n%s",
        final_df.to_string(index=False)
    )

    return final_df


# ============================================================
# PART D: TERRITORY ROLLUP AGGREGATION
# ============================================================

def generate_territory_summary(final_df):

    summary_source = final_df.copy()


    # Identify delivered orders

    summary_source["delivered_flag"] = (
        summary_source["order_status"]
        == "DELIVERED"
    ).astype(int)


    # Calculate cold-chain vial count

    summary_source["cold_chain_vial_count"] = (
        np.where(
            summary_source["requires_cold_chain"],
            summary_source["vials_qty"],
            0
        )
    )


    # Group by territory and aggregate

    summary_df = (
        summary_source.groupby(
            "territory",
            as_index=False
        )
        .agg(
            total_valid_orders=(
                "order_id",
                "count"
            ),
            delivered_orders=(
                "delivered_flag",
                "sum"
            ),
            total_vials_sold=(
                "vials_qty",
                "sum"
            ),
            cold_chain_vials=(
                "cold_chain_vial_count",
                "sum"
            ),
            total_net_revenue=(
                "final_net_revenue",
                "sum"
            )
        )
    )


    # Round total revenue

    summary_df["total_net_revenue"] = (
        summary_df["total_net_revenue"]
        .round(2)
    )


    # Calculate average revenue per order

    summary_df["avg_order_revenue"] = (
        summary_df["total_net_revenue"]
        / summary_df["total_valid_orders"]
    ).round(2)


    # Sort territory names

    summary_df = summary_df.sort_values(
        "territory"
    ).reset_index(drop=True)

    logging.info(
        "Territory summaries generated: %d",
        len(summary_df)
    )

    logging.info(
        "Territory performance summary:\n%s",
        summary_df.to_string(index=False)
    )

    return summary_df


# ============================================================
# PART E: IDEMPOTENT DATABASE PERSISTENCE
# ============================================================

def persist_to_database(
    final_df,
    quarantine_df,
    summary_df
):

    # Start a single database transaction

    with engine.begin() as conn:


        # Truncate existing records

        conn.execute(
            text("""
                TRUNCATE TABLE
                    wrangled_specialty_sales,
                    quarantine_rejected_orders,
                    territory_performance_summary
                RESTART IDENTITY;
            """)
        )

        logging.info(
            "Existing target records truncated successfully"
        )


        # Load final specialty sales

        final_df.to_sql(
            name="wrangled_specialty_sales",
            con=conn,
            if_exists="append",
            index=False
        )

        logging.info(
            "Specialty sales records inserted: %d",
            len(final_df)
        )


        # Load quarantined orders

        quarantine_df.to_sql(
            name="quarantine_rejected_orders",
            con=conn,
            if_exists="append",
            index=False
        )

        logging.info(
            "Quarantine records inserted: %d",
            len(quarantine_df)
        )


        # Load territory performance summary

        summary_df.to_sql(
            name="territory_performance_summary",
            con=conn,
            if_exists="append",
            index=False
        )

        logging.info(
            "Territory summary records inserted: %d",
            len(summary_df)
        )


    # Transaction commits automatically

    logging.info(
        "Database transaction committed successfully"
    )


# ============================================================
# MAIN FUNCTION
# ============================================================

def main():

    try:

        logging.info("-" * 70)

        logging.info(
            "PART B: STANDARDIZATION AND QUARANTINE"
        )


        # Read input datasets

        erp_df, adjustments_df, pricing_df = (
            read_input_files()
        )


        # Standardize, deduplicate and quarantine

        (
            valid_df,
            quarantine_df,
            adjustments_df,
            pricing_df
        ) = standardize_and_quarantine(
            erp_df,
            adjustments_df,
            pricing_df
        )


        logging.info("-" * 70)

        logging.info(
            "PART C: ENRICHMENT AND BUSINESS RULES"
        )


        # Enrich valid records

        final_df = enrich_and_transform(
            valid_df,
            adjustments_df,
            pricing_df
        )


        logging.info("-" * 70)

        logging.info(
            "PART D: TERRITORY AGGREGATION"
        )


        # Generate regional summary

        summary_df = generate_territory_summary(
            final_df
        )


        logging.info("-" * 70)

        logging.info(
            "PART E: DATABASE PERSISTENCE"
        )


        # Load all three DataFrames

        persist_to_database(
            final_df,
            quarantine_df,
            summary_df
        )


        # Final execution summary

        logging.info("=" * 70)

        logging.info(
            "FINAL PIPELINE EXECUTION SUMMARY"
        )

        logging.info("=" * 70)

        logging.info(
            "Original ERP records: %d",
            len(erp_df)
        )

        logging.info(
            "Final specialty sales records: %d",
            len(final_df)
        )

        logging.info(
            "Quarantined records: %d",
            len(quarantine_df)
        )

        logging.info(
            "Territory summary records: %d",
            len(summary_df)
        )

        logging.info(
            "Total vials sold: %d",
            final_df["vials_qty"].sum()
        )

        logging.info(
            "Total net revenue: %.2f",
            final_df["final_net_revenue"].sum()
        )

        logging.info(
            "Execution log saved at: %s",
            timestamped_log
        )

        logging.info(
            "PIPELINE COMPLETED SUCCESSFULLY"
        )

        logging.info("=" * 70)

        return 0

    except Exception:

        logging.exception(
            "Pipeline execution failed"
        )

        return 1

    finally:

        engine.dispose()

        logging.info(
            "Database connection resources released"
        )


# Execute main function

if __name__ == "__main__":

    sys.exit(main())
