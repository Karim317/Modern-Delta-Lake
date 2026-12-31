
import duckdb

# --------------------------------------------------
# 1. Connect to DuckDB
# --------------------------------------------------

con = duckdb.connect("data/processed/taxi_analytics.duckdb")

# --------------------------------------------------
# 2. Register Gold Parquet datasets as views
# --------------------------------------------------

con.execute("""
    CREATE OR REPLACE VIEW daily_metrics AS
    SELECT * FROM read_parquet('data/processed/daily_metrics/*.parquet')
""")

con.execute("""
    CREATE OR REPLACE VIEW hourly_demand AS
    SELECT * FROM read_parquet('data/processed/hourly_demand/*.parquet')
""")

con.execute("""
    CREATE OR REPLACE VIEW payment_analysis AS
    SELECT * FROM read_parquet('data/processed/payment_analysis/*.parquet')
""")

con.execute("""
    CREATE OR REPLACE VIEW pickup_location_metrics AS
    SELECT * FROM read_parquet('data/processed/pickup_location_metrics/*.parquet')
""")

# --------------------------------------------------
# 3. Overall business metrics
# --------------------------------------------------

print("\n========== OVERALL BUSINESS METRICS ==========")

result = con.execute("""
    SELECT
        SUM(total_trips) AS total_trips,
        ROUND(SUM(total_revenue), 2) AS total_revenue,
        ROUND(
            SUM(total_revenue) / SUM(total_trips), 2
        ) AS average_revenue_per_trip
    FROM daily_metrics
""").fetchdf()

print(result.to_string(index=False))

# --------------------------------------------------
# 4. Busiest pickup date
# --------------------------------------------------

print("\n========== BUSIEST PICKUP DATE ==========")

result = con.execute("""
    SELECT *
    FROM daily_metrics
    ORDER BY total_trips DESC
    LIMIT 5
""").fetchdf()

print(result.to_string(index=False))

# --------------------------------------------------
# 5. Hourly demand
# --------------------------------------------------

print("\n========== HOURLY DEMAND ==========")

result = con.execute("""
    SELECT *
    FROM hourly_demand
    ORDER BY total_trips DESC
    LIMIT 5
""").fetchdf()

print(result.to_string(index=False))

# --------------------------------------------------
# 6. Payment analysis
# --------------------------------------------------

print("\n========== PAYMENT ANALYSIS ==========")

result = con.execute("""
    SELECT *
    FROM payment_analysis
    ORDER BY total_revenue DESC
""").fetchdf()

print(result.to_string(index=False))

# --------------------------------------------------
# 7. Top 10 pickup locations
# --------------------------------------------------

print("\n========== TOP 10 PICKUP LOCATIONS ==========")

result = con.execute("""
    SELECT *
    FROM pickup_location_metrics
    ORDER BY total_trips DESC
    LIMIT 10
""").fetchdf()

print(result.to_string(index=False))

# --------------------------------------------------
# 8. Close connection
# --------------------------------------------------

con.close()

print("\nDUCKDB ANALYTICS COMPLETED")
