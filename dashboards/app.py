import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px

# --- Page Configuration ---
st.set_page_config(page_title="News Analytics Dashboard", layout="wide")
st.title("📊 News Trends Dashboard (Gold Layer)")
st.markdown("This dashboard visualizes the data flowing through our Medallion Architecture.")

# --- Database Connection ---
# We use st.cache_data so it doesn't reload the database on every single click
@st.cache_data(ttl=60) 
def load_data():
    try:
        # Connect to your PostgreSQL database
        conn = psycopg2.connect(
            dbname="news_dw", 
            user="postgres", 
            password="admin123", 
            host="postgres_dw", 
            port="5432"
        )
        
        # Read the data into a Pandas DataFrame
        query = "SELECT title, source, published_date, category, ingestion_timestamp FROM articles_gold"
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Database connection failed: {e}")
        return pd.DataFrame()

# Load the data
df = load_data()

# --- Dashboard Layout ---
if not df.empty:
    # Top Row: Key Metrics
    st.subheader("Key Metrics")
    col1, col2, col3 = st.columns(3)
    col1.metric("Total Articles Collected", len(df))
    col2.metric("Unique Sources", df['source'].nunique())
    col3.metric("Latest Ingestion", df['ingestion_timestamp'].max().strftime("%Y-%m-%d %H:%M"))

    st.divider()

    # Middle Row: Charts
    st.subheader("Visualizations")
    
    # Calculate articles per source
    source_counts = df['source'].value_counts().reset_index()
    source_counts.columns = ['Source', 'Count']
    
    # Create a nice bar chart using Plotly
    fig = px.bar(
        source_counts, 
        x='Source', 
        y='Count', 
        color='Source', 
        title="Number of Articles by Source [cite: 111, 115]"
    )
    st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # Bottom Row: Raw Data Table
    st.subheader("Latest Articles (Data Warehouse View)")
    st.dataframe(
        df[['title', 'source', 'published_date']].sort_values(by='published_date', ascending=False).head(15),
        use_container_width=True
    )

else:
    st.warning("No data found in the Data Warehouse. Make sure your pipeline scripts have been run!")