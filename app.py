import streamlit as st
import pandas as pd
from html import escape

# ==========================================================
# 1. PAGE CONFIGURATION
# ==========================================================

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

# ==========================================================
# 2. LOAD AGGREGATED DATA
# ==========================================================

@st.cache_data
def load_data():
    df = pd.read_csv(
        "data/processed/dashboard_summary.csv"
    )

    df["order_week"] = pd.to_datetime(df["order_week"])

    launch_date = pd.Timestamp("2026-09-28")

    df["week_number"] = (
        ((df["order_week"] - launch_date).dt.days // 7) + 1
    )

    df["week_label"] = (
        "Week " + df["week_number"].astype(str)
    )

    return df


df = load_data()

# ==========================================================
# 3. SIDEBAR FILTERS
# ==========================================================

st.sidebar.header("🔎 Dashboard Filters")

city_options = sorted(df["city"].dropna().unique())

selected_cities = st.sidebar.multiselect(
    "Select City",
    city_options,
    default=city_options
)

band_options = sorted(df["hour_band"].dropna().unique())

selected_bands = st.sidebar.multiselect(
    "Select Hour Band",
    band_options,
    default=band_options
)

week_options = (
    df[["week_number", "week_label"]]
    .drop_duplicates()
    .sort_values("week_number")["week_label"]
    .tolist()
)

selected_weeks = st.sidebar.multiselect(
    "Select Week",
    week_options,
    default=week_options
)

group_options = sorted(
    df["experiment_group"].dropna().unique()
)

selected_groups = st.sidebar.multiselect(
    "Select Experiment Group",
    group_options,
    default=group_options
)

# ==========================================================
# 4. APPLY FILTERS
# ==========================================================

filtered_df = df[
    df["city"].isin(selected_cities)
    & df["hour_band"].isin(selected_bands)
    & df["week_label"].isin(selected_weeks)
    & df["experiment_group"].isin(selected_groups)
].copy()

# ==========================================================
# 5. CALCULATE KPIs
# ==========================================================

def calculate_metrics(data):
    orders = int(data["total_orders"].sum())
    gmv = data["total_gmv"].sum()
    margin = data["total_margin"].sum()

    valid = data["valid_delivery_times"].sum()
    on_time = data["on_time_orders"].sum()

    return {
        "orders": orders,
        "gmv": gmv,
        "margin": margin,
        "aov": gmv / orders if orders else 0,
        "margin_per_order": margin / orders if orders else 0,
        "on_time_rate": (
            on_time / valid * 100 if valid else 0
        )
    }


metrics = calculate_metrics(filtered_df)

# ==========================================================
# 6. CUSTOM KPI STYLING
# ==========================================================

st.markdown("""
<style>
h1 {
    font-size: 42px !important;
    font-weight: 800 !important;
}

h2 {
    font-size: 30px !important;
}

h3 {
    font-size: 25px !important;
}

p {
    font-size: 18px !important;
}

[data-testid="stSidebar"] label {
    font-size: 18px !important;
}

.kpi-card {
    background: linear-gradient(135deg, #172554, #1e40af);
    padding: 26px;
    border-radius: 16px;
    margin-bottom: 18px;
    min-height: 155px;
    box-shadow: 0 4px 12px rgba(0, 0, 0, 0.15);
}

.kpi-title {
    font-size: 19px !important;
    font-weight: 600;
    color: #dbeafe;
    margin-bottom: 14px;
}

.kpi-value {
    font-size: 36px !important;
    font-weight: 800;
    color: white;
    overflow-wrap: anywhere;
}
</style>
""", unsafe_allow_html=True)


def kpi_card(title, value):
    html = (
        '<div class="kpi-card">'
        f'<div class="kpi-title">{escape(str(title))}</div>'
        f'<div class="kpi-value">{escape(str(value))}</div>'
        '</div>'
    )

    st.markdown(html, unsafe_allow_html=True)

# ==========================================================
# 7. DISPLAY KPI CARDS
# ==========================================================

st.subheader("📊 Key Performance Indicators")

col1, col2, col3 = st.columns(3)

with col1:
    kpi_card("📦 Total Orders", f"{metrics['orders']:,}")

with col2:
    kpi_card("💰 Total GMV", f"₹{metrics['gmv']:,.0f}")

with col3:
    kpi_card("🛒 Average Order Value", f"₹{metrics['aov']:,.0f}")

col4, col5, col6 = st.columns(3)

with col4:
    kpi_card(
        "📈 Contribution Margin / Order",
        f"₹{metrics['margin_per_order']:,.2f}"
    )
with col5:
    kpi_card(
        "🔁 Overall Night Repeat Rate",
        "85.72%"
    )

with col6:
    kpi_card(
        "⏱️ On-Time Delivery",
        f"{metrics['on_time_rate']:.1f}%"
    )
st.caption(
    "Night repeat rate (85.72%) is calculated for all night "
    "orders since launch and remains fixed when filters change."
)
# ==========================================================
# 8. PROFITABILITY SUMMARY
# ==========================================================

st.subheader("💰 Profitability Summary")

kpi_card(
    "Total Contribution Profit/Loss",
    f"₹{metrics['margin']:,.0f}"
)

# ==========================================================
# 9. DRILL-DOWN ANALYSIS
# ==========================================================

st.subheader("🔍 Detailed Business Analysis")

st.caption(
    "Explore profitability and order performance "
    "by city, hour band, and week."
)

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

    city_metrics = calculate_metrics(city_df)

    city_summary = pd.DataFrame({
        "Metric": [
            "Total Orders",
            "Total GMV",
            "Contribution Margin",
            "Margin Per Order",
            "On-Time Delivery %"
        ],
        "Value": [
            f"{city_metrics['orders']:,}",
            f"₹{city_metrics['gmv']:,.0f}",
            f"₹{city_metrics['margin']:,.0f}",
            f"₹{city_metrics['margin_per_order']:,.2f}",
            f"{city_metrics['on_time_rate']:.1f}%"
        ]
    })

    st.dataframe(
        city_summary,
        hide_index=True,
        use_container_width=True
    )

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
            band_df.groupby(
                ["week_number", "week_label"],
                as_index=False
            )
            .agg(
                total_orders=("total_orders", "sum"),
                total_gmv=("total_gmv", "sum"),
                total_margin=("total_margin", "sum"),
                on_time_orders=("on_time_orders", "sum"),
                valid_delivery_times=("valid_delivery_times", "sum")
            )
            .sort_values("week_number")
        )

        band_summary["margin_per_order"] = (
            band_summary["total_margin"]
            / band_summary["total_orders"].replace(0, float("nan"))
        )

        band_summary["on_time_rate"] = (
            band_summary["on_time_orders"]
            / band_summary["valid_delivery_times"].replace(
                0, float("nan")
            )
            * 100
        )

        st.dataframe(
            band_summary.drop(
                columns=["week_number"]
            ).round(2),
            hide_index=True,
            use_container_width=True
        )

        drill_week = st.selectbox(
            "Step 3: Select Week",
            options=band_summary["week_label"].tolist(),
            index=None,
            placeholder="Choose a week"
        )

        if drill_week:
            week_df = band_df[
                band_df["week_label"] == drill_week
            ]

            week_metrics = calculate_metrics(week_df)

            st.markdown(
                f"### 📅 {drill_city} | "
                f"{drill_band} | {drill_week}"
            )

            st.write(
                "**Total Orders:**",
                f"{week_metrics['orders']:,}"
            )

            st.write(
                "**Total GMV:**",
                f"₹{week_metrics['gmv']:,.0f}"
            )

            st.write(
                "**Total Contribution Margin:**",
                f"₹{week_metrics['margin']:,.0f}"
            )

            st.write(
                "**Margin Per Order:**",
                f"₹{week_metrics['margin_per_order']:,.2f}"
            )

            st.write(
                "**On-Time Delivery:**",
                f"{week_metrics['on_time_rate']:.1f}%"
            )

            st.markdown("#### 📋 Aggregated Business Data")

            st.dataframe(
                week_df.drop(
                    columns=[
                        "week_number",
                        "week_label"
                    ],
                    errors="ignore"
                ).round(2),
                hide_index=True,
                use_container_width=True
            )

# ==========================================================
# 10. DISPLAY FILTERED AGGREGATED DATA
# ==========================================================

st.subheader("📋 Filtered Business Data")

st.write(
    "Total Orders:",
    f"{metrics['orders']:,}"
)

st.dataframe(
    filtered_df.drop(
        columns=["week_number", "week_label"],
        errors="ignore"
    ).round(2),
    hide_index=True,
    use_container_width=True
)