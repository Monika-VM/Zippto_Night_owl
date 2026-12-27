# ==========================================================
# ZIP PTO NIGHT OWL - STREAMLIT DASHBOARD
# INTERACTIVE FILTERS AND CUSTOM KPI CARDS
# ==========================================================

import streamlit as st
import pandas as pd
from html import escape

# ----------------------------------------------------------
# 1. PAGE CONFIGURATION
# ----------------------------------------------------------

st.set_page_config(
    page_title="Zippto Night Owl Dashboard",
    page_icon="🌙",
    layout="wide"
)

st.title("🌙 Zippto Night Owl Analytics")

st.caption(
    "Interactive analysis of late-night grocery orders, "
    "customer behavior, and profitability."
)


# ----------------------------------------------------------
# 2. LOAD AND PREPARE DATA
# ----------------------------------------------------------

@st.cache_data
def load_data():

    df = pd.read_csv(
        "data/processed/dashboard_data.csv"
    )

    # Convert order_week to datetime
    df["order_week"] = pd.to_datetime(
        df["order_week"]
    )

    # Create week numbers based on launch date
    launch_date = pd.Timestamp("2026-09-28")

    df["week_number"] = (
        ((df["order_week"] - launch_date).dt.days // 7) + 1
    )

    # Create Week 1, Week 2, etc.
    df["week_label"] = (
        "Week " + df["week_number"].astype(str)
    )

    # Convert on_time to Boolean
    df["on_time"] = (
        df["on_time"].astype(str).str.strip().str.lower() == "true"
    )

    return df


df = load_data()


# ----------------------------------------------------------
# 3. SIDEBAR FILTERS
# ----------------------------------------------------------

st.sidebar.header("🔎 Dashboard Filters")

# City filter
city_options = sorted(
    df["city"].dropna().unique()
)

selected_cities = st.sidebar.multiselect(
    "Select City",
    options=city_options,
    default=city_options
)

# Hour-band filter
band_options = sorted(
    df["hour_band"].dropna().unique()
)

selected_bands = st.sidebar.multiselect(
    "Select Hour Band",
    options=band_options,
    default=band_options
)

# Week filter
week_options = (
    df[["week_number", "week_label"]]
    .drop_duplicates()
    .sort_values("week_number")["week_label"]
    .tolist()
)

selected_weeks = st.sidebar.multiselect(
    "Select Week",
    options=week_options,
    default=week_options
)

# Experiment-group filter
group_options = sorted(
    df["experiment_group"].dropna().unique()
)

selected_groups = st.sidebar.multiselect(
    "Select Experiment Group",
    options=group_options,
    default=group_options
)


# ----------------------------------------------------------
# 4. APPLY FILTERS
# ----------------------------------------------------------

filtered_df = df[
    df["city"].isin(selected_cities)
    & df["hour_band"].isin(selected_bands)
    & df["week_label"].isin(selected_weeks)
    & df["experiment_group"].isin(selected_groups)
].copy()


# ----------------------------------------------------------
# 5. CALCULATE KPIs
# ----------------------------------------------------------

# Total orders
total_orders = len(filtered_df)

# Total GMV
total_gmv = filtered_df["gmv"].sum()

# Average Order Value
aov = (
    total_gmv / total_orders
    if total_orders > 0
    else 0
)

# Contribution Margin per Order
margin_per_order = (
    filtered_df["contribution_margin"].sum() / total_orders
    if total_orders > 0
    else 0
)

# Repeat Rate
# Percentage of customers with at least 2 orders
# within the selected filters

customer_orders = (
    filtered_df.groupby("customer_id").size()
)

repeat_rate = (
    (customer_orders >= 2).mean() * 100
    if len(customer_orders) > 0
    else 0
)

# On-Time Delivery Percentage
on_time_rate = (
    filtered_df["on_time"].mean() * 100
    if total_orders > 0
    else 0
)

total_margin = filtered_df["contribution_margin"].sum()

# ----------------------------------------------------------
# 6. CUSTOM KPI CARD STYLING
# ----------------------------------------------------------
# ==========================================================
# CUSTOM DASHBOARD FONT SIZES AND KPI CARD STYLING
# ==========================================================

st.markdown("""
<style>

/* Dashboard title */
h1 {
    font-size: 42px !important;
    font-weight: 800 !important;
}

/* Section headings */
h2 {
    font-size: 30px !important;
}

h3 {
    font-size: 25px !important;
}

/* Normal dashboard text */
p {
    font-size: 18px !important;
}

/* Sidebar labels */
[data-testid="stSidebar"] label {
    font-size: 18px !important;
}

/* KPI card design */
.kpi-card {
    background: linear-gradient(135deg, #172554, #1e40af);
    padding: 26px;
    border-radius: 16px;
    margin-bottom: 18px;
    min-height: 155px;
    box-shadow: 0 4px 12px rgba(0, 0, 0, 0.15);
}

/* KPI titles */
.kpi-title {
    font-size: 19px !important;
    font-weight: 600;
    color: #dbeafe;
    margin-bottom: 14px;
}

/* KPI values */
.kpi-value {
    font-size: 36px !important;
    font-weight: 800;
    color: white;
    overflow-wrap: anywhere;
}

</style>
""", unsafe_allow_html=True)


# ----------------------------------------------------------
# 7. FUNCTION TO DISPLAY CUSTOM KPI CARDS
# ----------------------------------------------------------
# ----------------------------------------------------------
# FIXED CUSTOM KPI CARD FUNCTION
# ----------------------------------------------------------

def kpi_card(title, value):
    html = (
        f'<div class="kpi-card">'
        f'<div class="kpi-title">{escape(str(title))}</div>'
        f'<div class="kpi-value">{escape(str(value))}</div>'
        f'</div>'
    )

    st.markdown(
        html,
        unsafe_allow_html=True
    )


# ----------------------------------------------------------
# 8. DISPLAY SIX KPI CARDS
# ----------------------------------------------------------

st.subheader("📊 Key Performance Indicators")

# First row
col1, col2, col3 = st.columns(3)

with col1:
    kpi_card(
        "📦 Total Orders",
        f"{total_orders:,}"
    )

with col2:
    kpi_card(
        "💰 Total GMV",
        f"₹{total_gmv:,.0f}"
    )

with col3:
    kpi_card(
        "🛒 Average Order Value",
        f"₹{aov:,.0f}"
    )


# Second row
col4, col5, col6 = st.columns(3)

with col4:
    kpi_card(
        "📈 Contribution Margin / Order",
        f"₹{margin_per_order:,.2f}"
    )

with col5:
    kpi_card(
        "🔁 Repeat Customer Rate",
        f"{repeat_rate:.1f}%"
    )

with col6:
    kpi_card(
        "⏱️ On-Time Delivery",
        f"{on_time_rate:.1f}%"
    )

# ----------------------------------------------------------
# ----------------------------------------------------------

st.subheader("💰 Profitability Summary")

kpi_card(
    "Total Contribution Profit/Loss",
    f"₹{total_margin:,.0f}"
)
# ==========================================================
# 9. DRILL-DOWN ANALYSIS
# CITY → HOUR BAND → WEEK
# ==========================================================

st.subheader("🔍 Detailed Business Analysis")

st.caption(
    "Explore profitability and order performance "
    "by city, hour band, and week."
)

# ----------------------------------------------------------
# 1. SELECT CITY
# ----------------------------------------------------------

drill_city = st.selectbox(
    "Step 1: Select a City",
    options=sorted(filtered_df["city"].dropna().unique()),
    index=None,
    placeholder="Choose a city"
)

if drill_city:

    city_df = filtered_df[
        filtered_df["city"] == drill_city
    ]

    st.markdown(f"### 📍 {drill_city} Performance")

    # City summary
    city_summary = pd.DataFrame({
        "Metric": [
            "Total Orders",
            "Total GMV",
            "Contribution Margin",
            "Margin Per Order",
            "On-Time Delivery %"
        ],
        "Value": [
            f"{len(city_df):,}",
            f"₹{city_df['gmv'].sum():,.0f}",
            f"₹{city_df['contribution_margin'].sum():,.0f}",
            f"₹{city_df['contribution_margin'].mean():,.2f}",
            f"{city_df['on_time'].mean() * 100:.1f}%"
        ]
    })

    st.dataframe(
        city_summary,
        hide_index=True,
        use_container_width=True
    )

    # ------------------------------------------------------
    # 2. SELECT HOUR BAND
    # ------------------------------------------------------

    drill_band = st.selectbox(
        "Step 2: Select Hour Band",
        options=sorted(city_df["hour_band"].dropna().unique()),
        index=None,
        placeholder="Choose Night or Day"
    )

    if drill_band:

        band_df = city_df[
            city_df["hour_band"] == drill_band
        ]

        st.markdown(
            f"### 🕒 {drill_city} - {drill_band} Orders"
        )

        band_summary = (
            band_df
            .groupby("week_label", as_index=False)
            .agg(
                total_orders=("order_id", "count"),
                total_gmv=("gmv", "sum"),
                total_margin=("contribution_margin", "sum"),
                on_time_rate=("on_time", "mean")
            )
        )

        band_summary["margin_per_order"] = (
            band_summary["total_margin"]
            / band_summary["total_orders"]
        )

        band_summary["on_time_rate"] = (
            band_summary["on_time_rate"] * 100
        )

        st.dataframe(
            band_summary.round(2),
            hide_index=True,
            use_container_width=True
        )

        # --------------------------------------------------
        # 3. SELECT WEEK
        # --------------------------------------------------

        drill_week = st.selectbox(
            "Step 3: Select Week",
            options=sorted(
                band_df["week_label"].dropna().unique(),
                key=lambda x: int(x.split()[1])
            ),
            index=None,
            placeholder="Choose a week"
        )

        if drill_week:

            week_df = band_df[
                band_df["week_label"] == drill_week
            ]

            st.markdown(
                f"### 📅 {drill_city} | "
                f"{drill_band} | {drill_week}"
            )

            # Week summary
            st.write(
                "**Total Orders:**",
                f"{len(week_df):,}"
            )

            st.write(
                "**Total GMV:**",
                f"₹{week_df['gmv'].sum():,.0f}"
            )

            st.write(
                "**Total Contribution Margin:**",
                f"₹{week_df['contribution_margin'].sum():,.0f}"
            )

            st.write(
                "**Margin Per Order:**",
                f"₹{week_df['contribution_margin'].mean():,.2f}"
            )

            st.write(
                "**On-Time Delivery:**",
                f"{week_df['on_time'].mean() * 100:.1f}%"
            )

            # Display detailed records without original IDs
            st.markdown("#### 📋 Detailed Orders")

            st.dataframe(
                week_df.drop(
                    columns=["customer_id", "order_id"],
                    errors="ignore"
                ),
                hide_index=True,
                use_container_width=True
            )
# ----------------------------------------------------------
# 9. DISPLAY FILTERED DATA
# ----------------------------------------------------------

st.subheader("📋 Filtered Order Data")

st.write(
    "Total Records:",
    f"{total_orders:,}"
)

# Hide original customer and order identifiers
display_df = filtered_df.drop(
    columns=["customer_id", "order_id"],
    errors="ignore"
)

st.dataframe(
    display_df,
    use_container_width=True,
    hide_index=True
)