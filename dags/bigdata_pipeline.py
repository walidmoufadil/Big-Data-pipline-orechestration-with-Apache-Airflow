"""
Big Data Pipeline DAG - Airflow Lab

This DAG orchestrates a complete Big Data pipeline with the following stages:
1. Ingestion (Data Lake - RAW zone)
2. Validation
3. Transformation (PROCESSED zone)
4. Loading to Data Lakehouse (CURATED zone)
5. Analytics readiness
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import csv
import json
from typing import Dict, List

# ============================================================================
# Configuration - Data Zones
# ============================================================================
RAW = "/opt/airflow/data/raw"
PROCESSED = "/opt/airflow/data/processed"
CURATED = "/opt/airflow/data/curated"

# ============================================================================
# Task 1: Data Ingestion (Simulating data source ingestion into Data Lake)
# ============================================================================
def ingest_data(**context) -> None:
    """
    Simulate data ingestion from various sources into the Data Lake (RAW zone).
    In a real scenario, this would fetch data from APIs, databases, or streaming sources.
    """
    os.makedirs(RAW, exist_ok=True)
    
    # Sales data with more realistic structure
    sales_data = [
        {"client_id": "C001", "client_name": "Alice", "amount": 100.50, "product": "Laptop", "date": "2024-01-15"},
        {"client_id": "C002", "client_name": "Bob", "amount": 200.75, "product": "Phone", "date": "2024-01-15"},
        {"client_id": "C001", "client_name": "Alice", "amount": 150.25, "product": "Tablet", "date": "2024-01-16"},
        {"client_id": "C003", "client_name": "Charlie", "amount": 300.00, "product": "Monitor", "date": "2024-01-16"},
        {"client_id": "C002", "client_name": "Bob", "amount": 75.50, "product": "Keyboard", "date": "2024-01-17"},
        {"client_id": "C004", "client_name": "Diana", "amount": 450.00, "product": "Laptop", "date": "2024-01-17"},
        {"client_id": "C003", "client_name": "Charlie", "amount": 125.75, "product": "Mouse", "date": "2024-01-18"},
        {"client_id": "C001", "client_name": "Alice", "amount": 550.00, "product": "Desktop", "date": "2024-01-18"},
    ]
    
    # Write CSV file to RAW zone
    csv_path = f"{RAW}/sales.csv"
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["client_id", "client_name", "amount", "product", "date"])
        writer.writeheader()
        writer.writerows(sales_data)
    
    # Also create a metadata file to track ingestion
    metadata = {
        "ingestion_time": datetime.now().isoformat(),
        "source": "simulated_sales_system",
        "record_count": len(sales_data),
        "file_path": csv_path
    }
    
    with open(f"{RAW}/ingestion_metadata.json", "w") as f:
        json.dump(metadata, f, indent=2)
    
    print(f"✅ Data ingested successfully!")
    print(f"   - Records: {len(sales_data)}")
    print(f"   - Location: {csv_path}")


# ============================================================================
# Task 2: Data Validation
# ============================================================================
def validate_data(**context) -> None:
    """
    Validate the ingested data to ensure quality and completeness.
    This is a critical step before processing.
    """
    sales_path = f"{RAW}/sales.csv"
    metadata_path = f"{RAW}/ingestion_metadata.json"
    
    # Check if files exist
    if not os.path.exists(sales_path):
        raise ValueError(f"❌ Sales data file missing: {sales_path}")
    
    if not os.path.exists(metadata_path):
        raise ValueError(f"❌ Metadata file missing: {metadata_path}")
    
    # Validate CSV structure and data quality
    with open(sales_path, "r") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        
        # Check for required columns
        required_columns = {"client_id", "client_name", "amount", "product", "date"}
        actual_columns = set(reader.fieldnames) if reader.fieldnames else set()
        
        if not required_columns.issubset(actual_columns):
            missing = required_columns - actual_columns
            raise ValueError(f"❌ Missing required columns: {missing}")
        
        # Validate data types and values
        for i, row in enumerate(rows):
            if not row["client_id"]:
                raise ValueError(f"❌ Empty client_id at row {i+1}")
            try:
                amount = float(row["amount"])
                if amount < 0:
                    raise ValueError(f"❌ Negative amount at row {i+1}: {amount}")
            except ValueError:
                raise ValueError(f"❌ Invalid amount at row {i+1}: {row['amount']}")
    
    print(f"✅ Data validation passed!")
    print(f"   - Total records validated: {len(rows)}")
    print(f"   - All required columns present")
    print(f"   - All data types valid")


# ============================================================================
# Task 3: Data Transformation (Big Data Processing Simulation)
# ============================================================================
def transform_data(**context) -> None:
    """
    Transform and clean the data for the PROCESSED zone.
    In a real scenario, this would use Spark, Flink, or similar technologies.
    """
    os.makedirs(PROCESSED, exist_ok=True)
    
    # Read raw data
    with open(f"{RAW}/sales.csv", "r") as f:
        reader = csv.DictReader(f)
        raw_data = list(reader)
    
    # Transform data: add calculated fields and clean data
    transformed_data = []
    for row in raw_data:
        transformed_row = {
            "client_id": row["client_id"].strip().upper(),
            "client_name": row["client_name"].strip().title(),
            "amount": round(float(row["amount"]), 2),
            "product": row["product"].strip(),
            "date": row["date"],
            # Add calculated fields
            "amount_with_tax": round(float(row["amount"]) * 1.20, 2),  # 20% tax
            "category": categorize_product(row["product"]),
            "processed_at": datetime.now().isoformat()
        }
        transformed_data.append(transformed_row)
    
    # Write transformed data
    output_path = f"{PROCESSED}/sales_clean.csv"
    with open(output_path, "w", newline="") as f:
        fieldnames = ["client_id", "client_name", "amount", "product", "date", 
                      "amount_with_tax", "category", "processed_at"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(transformed_data)
    
    print(f"✅ Data transformation complete!")
    print(f"   - Records transformed: {len(transformed_data)}")
    print(f"   - Added tax calculations and product categories")
    print(f"   - Output: {output_path}")


def categorize_product(product: str) -> str:
    """Helper function to categorize products."""
    electronics = ["laptop", "phone", "tablet", "monitor", "desktop"]
    accessories = ["keyboard", "mouse", "headphones", "cable"]
    
    product_lower = product.lower()
    if product_lower in electronics:
        return "Electronics"
    elif product_lower in accessories:
        return "Accessories"
    else:
        return "Other"


# ============================================================================
# Task 4: Load to Data Lakehouse (CURATED Zone)
# ============================================================================
def load_lakehouse(**context) -> None:
    """
    Load processed data into the Data Lakehouse (CURATED zone).
    This zone contains reliable, analysis-ready data.
    Also creates aggregated views for analytics.
    """
    os.makedirs(CURATED, exist_ok=True)
    
    # Read processed data
    with open(f"{PROCESSED}/sales_clean.csv", "r") as f:
        reader = csv.DictReader(f)
        processed_data = list(reader)
    
    # Write curated data (final copy)
    with open(f"{CURATED}/sales_curated.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(processed_data)
    
    # Create aggregated views for analytics
    
    # 1. Sales by client
    client_totals: Dict[str, float] = {}
    client_names: Dict[str, str] = {}
    for row in processed_data:
        client_id = row["client_id"]
        client_totals[client_id] = client_totals.get(client_id, 0) + float(row["amount"])
        client_names[client_id] = row["client_name"]
    
    with open(f"{CURATED}/sales_by_client.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["client_id", "client_name", "total_sales"])
        for client_id, total in sorted(client_totals.items()):
            writer.writerow([client_id, client_names[client_id], round(total, 2)])
    
    # 2. Sales by category
    category_totals: Dict[str, float] = {}
    category_counts: Dict[str, int] = {}
    for row in processed_data:
        category = row["category"]
        category_totals[category] = category_totals.get(category, 0) + float(row["amount"])
        category_counts[category] = category_counts.get(category, 0) + 1
    
    with open(f"{CURATED}/sales_by_category.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["category", "total_sales", "transaction_count", "avg_sale"])
        for category, total in sorted(category_totals.items()):
            count = category_counts[category]
            avg = round(total / count, 2)
            writer.writerow([category, round(total, 2), count, avg])
    
    # 3. Daily sales summary
    daily_totals: Dict[str, float] = {}
    daily_counts: Dict[str, int] = {}
    for row in processed_data:
        date = row["date"]
        daily_totals[date] = daily_totals.get(date, 0) + float(row["amount"])
        daily_counts[date] = daily_counts.get(date, 0) + 1
    
    with open(f"{CURATED}/daily_sales.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "total_sales", "transaction_count"])
        for date, total in sorted(daily_totals.items()):
            writer.writerow([date, round(total, 2), daily_counts[date]])
    
    print(f"✅ Data loaded to Lakehouse (CURATED zone)!")
    print(f"   - Created: sales_curated.csv")
    print(f"   - Created: sales_by_client.csv")
    print(f"   - Created: sales_by_category.csv")
    print(f"   - Created: daily_sales.csv")


# ============================================================================
# Task 5: Analytics Readiness
# ============================================================================
def analytics(**context) -> None:
    """
    Final step: Verify data is ready for Business Intelligence and Machine Learning.
    Generate a summary report of available data assets.
    """
    curated_files = os.listdir(CURATED)
    
    print("=" * 60)
    print("🎉 Big Data Pipeline Complete!")
    print("=" * 60)
    print()
    print("📊 Data Assets Ready for Analytics:")
    print("-" * 40)
    
    for filename in sorted(curated_files):
        filepath = f"{CURATED}/{filename}"
        size = os.path.getsize(filepath)
        
        # Count records if CSV
        if filename.endswith(".csv"):
            with open(filepath, "r") as f:
                record_count = sum(1 for _ in f) - 1  # Exclude header
            print(f"   📁 {filename}")
            print(f"      - Size: {size} bytes")
            print(f"      - Records: {record_count}")
        else:
            print(f"   📁 {filename} ({size} bytes)")
    
    print()
    print("🔗 Next Steps:")
    print("   - Connect to BI tools (Tableau, Power BI, Superset)")
    print("   - Feed data to ML pipelines")
    print("   - Build real-time dashboards")
    print("=" * 60)


# ============================================================================
# DAG Definition
# ============================================================================
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="bigdata_pipeline_complete",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    description="Complete Big Data pipeline orchestrated with Apache Airflow",
    tags=["bigdata", "pipeline", "lab"],
) as dag:
    
    # Define tasks
    t1 = PythonOperator(
        task_id="ingest",
        python_callable=ingest_data,
        doc="Ingest raw data into Data Lake (RAW zone)"
    )
    
    t2 = PythonOperator(
        task_id="validate",
        python_callable=validate_data,
        doc="Validate data quality and completeness"
    )
    
    t3 = PythonOperator(
        task_id="transform",
        python_callable=transform_data,
        doc="Transform and clean data (PROCESSED zone)"
    )
    
    t4 = PythonOperator(
        task_id="load_lakehouse",
        python_callable=load_lakehouse,
        doc="Load data to Data Lakehouse (CURATED zone)"
    )
    
    t5 = PythonOperator(
        task_id="analytics",
        python_callable=analytics,
        doc="Verify analytics readiness"
    )
    
    # Define task dependencies (pipeline flow)
    t1 >> t2 >> t3 >> t4 >> t5
