import streamlit as st
import pandas as pd
import time
import os

st.set_page_config(page_title="🛡️ Zero-Day IDS Mission Control", layout="wide")

st.title("🛡️ Zero-Day Attack Detection System")
st.markdown("**Engine:** Deep Autoencoder (Unsupervised Learning) | **Architecture:** Multi-Agent Microservices")

LOG_FILE = '/app/data/events.csv'

# Layout
kpi1, kpi2, kpi3, kpi4 = st.columns(4)
chart_col, data_col = st.columns([2, 1])

def load_data():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=['timestamp', 'status', 'confidence', 'loss'])
    try:
        return pd.read_csv(LOG_FILE)
    except:
        return pd.DataFrame(columns=['timestamp', 'status', 'confidence', 'loss'])

while True:
    df = load_data()
    
    if not df.empty:
        # Metrics
        total_scanned = len(df)
        attacks = df[df['status'] == 'ATTACK']
        attack_count = len(attacks)
        benign_count = total_scanned - attack_count
        avg_loss = df['loss'].mean()

        with kpi1: st.metric("Total Flows", total_scanned)
        with kpi2: st.metric("Normal Traffic", benign_count)
        with kpi3: st.metric("🚨 Zero-Day Threats", attack_count, delta_color="inverse")
        with kpi4: st.metric("Avg Anomaly Score", f"{avg_loss:.4f}")

        # Visuals
        with chart_col:
            st.subheader("Real-Time Anomaly Score (Reconstruction Error)")
            # We chart the 'loss' to show how 'weird' the packet is
            st.line_chart(df['loss'])
        
        with data_col:
            st.subheader("Recent Alerts")
            st.dataframe(df.tail(10).iloc[::-1][['timestamp', 'status', 'loss']], width='stretch')

    time.sleep(1)
    st.rerun()