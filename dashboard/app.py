
import streamlit as st
import duckdb
import pandas as pd

# --------------------------------------------------
# 1. Page configuration
# --------------------------------------------------

st.set_page_config(
    page_title="NYC Taxi Analytics",
    page_icon="🚕",
    layout="wide",
)

# --------------------------------------------------
# 2. Dashboard title
# --------------------------------------------------

st.title("🚕 NYC Yellow Taxi Analytics")
st.caption("January 2025 | Data Lakehouse Analytics")

# --------------------------------------------------
# 3. Connect to DuckDB
# --------------------------------------------------

@st.cache_resource
def get_connection():
    return duckdb.connect(
        "data/processed/taxi_analytics.duckdb",
        read_only=True,
    )

con = get_connection()

# --------------------------------------------------
# 4. Load Gold datasets
# --------------------------------------------------

@st.cache_data
def load_data():
    connection = get_connection()

    daily = connection.execute("""
        SELECT *
        FROM read_parquet('data/processed/daily_metrics/*.parquet')
        ORDER BY pickup_date
    """).fetchdf()

    hourly = connection.execute("""
        SELECT *
        FROM read_parquet('data/processed/hourly_demand/*.parquet')
        ORDER BY pickup_hour
    """).fetchdf()

    payment = connection.execute("""
        SELECT *
        FROM read_parquet('data/processed/payment_analysis/*.parquet')
        ORDER BY total_revenue DESC
    """).fetchdf()

    locations = connection.execute("""
        SELECT *
        FROM read_parquet('data/processed/pickup_location_metrics/*.parquet')
        ORDER BY total_trips DESC
    """).fetchdf()

    return daily, hourly, payment, locations


daily, hourly, payment, locations = load_data()


# --------------------------------------------------
# Enrich pickup metrics with NYC Taxi Zone names
# --------------------------------------------------

zone_lookup = pd.read_csv("data/lookup/taxi_zone_lookup.csv")

locations = locations.merge(
    zone_lookup,
    left_on="PULocationID",
    right_on="LocationID",
    how="left",
)


st.success("Gold datasets loaded successfully!")


# --------------------------------------------------
# 5. Calculate overall KPIs
# --------------------------------------------------

total_trips = int(daily["total_trips"].sum())
total_revenue = daily["total_revenue"].sum()
average_fare = total_revenue / total_trips

busiest_hour = hourly.loc[hourly["total_trips"].idxmax()]
busiest_day = daily.loc[daily["total_trips"].idxmax()]

# --------------------------------------------------
# 6. Display KPI cards
# --------------------------------------------------

st.header("Business Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Total Trips",
    f"{total_trips:,}"
)

col2.metric(
    "Total Revenue",
    f"${total_revenue:,.2f}"
)

col3.metric(
    "Average Fare",
    f"${average_fare:.2f}"
)

col4.metric(
    "Busiest Hour",
    f"{int(busiest_hour['pickup_hour']):02d}:00"
)

st.divider()

# --------------------------------------------------
# 7. Key business insights
# --------------------------------------------------

st.subheader("Key Insights")

col1, col2 = st.columns(2)

with col1:
    st.metric(
        "Busiest Day",
        str(pd.to_datetime(busiest_day["pickup_date"]).date()),
        f"{int(busiest_day['total_trips']):,} trips"
    )

with col2:
    st.metric(
        "Top Pickup Zone",
        str(locations.iloc[0]["Zone"]),
        f"{int(locations.iloc[0]['total_trips']):,} trips"
    )


# --------------------------------------------------
# 8. Daily Performance
# --------------------------------------------------

st.header("Daily Performance")

col1, col2 = st.columns(2)

with col1:
    st.subheader("Daily Trips")

    st.bar_chart(
        daily.set_index("pickup_date")["total_trips"],
        y_label="Number of Trips",
        x_label="Date",
    )

with col2:
    st.subheader("Daily Revenue")

    st.line_chart(
        daily.set_index("pickup_date")["total_revenue"],
        y_label="Revenue (USD)",
        x_label="Date",
    )


# --------------------------------------------------
# 9. Hourly Demand Analysis
# --------------------------------------------------

st.header("Hourly Demand Analysis")

st.bar_chart(
    hourly.set_index("pickup_hour")["total_trips"],
    y_label="Number of Trips",
    x_label="Hour of Day",
)

# --------------------------------------------------
# 10. Payment Analysis
# --------------------------------------------------

st.header("Payment Analysis")

payment_display = payment.copy()

payment_display["payment_type"] = (
    payment_display["payment_type"].astype(str)
)

st.bar_chart(
    payment_display.set_index("payment_type")["total_revenue"],
    y_label="Revenue (USD)",
    x_label="Payment Type",
)

st.dataframe(
    payment,
    use_container_width=True,
)



# --------------------------------------------------
# 11. Top 10 Pickup Locations
# --------------------------------------------------

st.header("Top 10 Pickup Locations")

top_locations = locations.head(10).copy()

top_locations["location_name"] = (
    top_locations["Zone"] + " (" + top_locations["Borough"] + ")"
)

st.bar_chart(
    top_locations.set_index("location_name")["total_trips"],
    y_label="Number of Trips",
    x_label="Pickup Zone",
)

st.subheader("Pickup Location Details")

st.dataframe(
    top_locations[
        [
            "PULocationID",
            "Zone",
            "Borough",
            "total_trips",
            "total_revenue",
            "average_fare",
            "average_distance",
        ]
    ],
    use_container_width=True,
)


# --------------------------------------------------
# 12. Dashboard Footer
# --------------------------------------------------

st.divider()

st.caption(
    "Data source: NYC TLC Yellow Taxi Trip Records | January 2025"
)


# --------------------------------------------------
# 13. Trips by Borough
# --------------------------------------------------

st.header("Trips by Borough")

borough_metrics = (
    locations.groupby("Borough", as_index=False)
    .agg(
        total_trips=("total_trips", "sum"),
        total_revenue=("total_revenue", "sum"),
    )
    .sort_values("total_trips", ascending=False)
)

st.bar_chart(
    borough_metrics.set_index("Borough")["total_trips"],
    y_label="Number of Trips",
    x_label="Borough",
)

st.dataframe(
    borough_metrics,
    use_container_width=True,
)
