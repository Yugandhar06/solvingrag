"""
Live Wealth & Compliance Sentinel Dashboard
"""

import streamlit as st
import os
import json
import redis
import mysql.connector
from mysql.connector import Error as MySQLError
from typing import List, Dict
import time

from src.compliance_agent import ComplianceAgent
from src.vector_search import VectorSearch

# -------------------------------------------------
# Page Config
# -------------------------------------------------
st.set_page_config(
    page_title="Compliance Sentinel",
    page_icon="🛡️",
    layout="wide",
)

# -------------------------------------------------
# Session State
# -------------------------------------------------
def init_state():
    for k in [
        "db", "redis", "vector", "agent", "severity_filter"
    ]:
        st.session_state.setdefault(k, None)

# -------------------------------------------------
# Connections
# -------------------------------------------------
def mysql_connect(retries=10, delay=3):
    for _ in range(retries):
        try:
            return mysql.connector.connect(
                host=os.getenv("MYSQL_HOST", "mysql"),
                port=int(os.getenv("MYSQL_PORT", 3306)),
                database=os.getenv("MYSQL_DB", "compliance_db"),
                user=os.getenv("MYSQL_USER"),
                password=os.getenv("MYSQL_PASSWORD"),
                connection_timeout=5,
            )
        except MySQLError:
            time.sleep(delay)
    raise RuntimeError("MySQL unavailable")

def init_connections():
    if not st.session_state.redis:
        r = redis.Redis(
            host=os.getenv("REDIS_HOST", "redis"),
            port=int(os.getenv("REDIS_PORT", 6379)),
            decode_responses=True
        )
        r.ping()
        st.session_state.redis = r

    if not st.session_state.db:
        st.session_state.db = mysql_connect()

    if not st.session_state.vector:
        st.session_state.vector = VectorSearch(
            qdrant_host=os.getenv("QDRANT_HOST", "qdrant"),
            qdrant_port=int(os.getenv("QDRANT_PORT", 6333)),
            collection_name="compliance_documents",
        )

    if not st.session_state.agent:
        st.session_state.agent = ComplianceAgent(
            model_name=st.session_state.get("model", "gpt-4-turbo-preview")
        )

# -------------------------------------------------
# Data Fetchers
# -------------------------------------------------
def fetch_alerts() -> List[Dict]:
    cur = st.session_state.db.cursor(dictionary=True)
    severities = st.session_state.severity_filter or []

    if severities:
        q = ",".join(["%s"] * len(severities))
        cur.execute(
            f"""
            SELECT * FROM compliance_alerts
            WHERE severity IN ({q})
            ORDER BY timestamp DESC
            LIMIT 50
            """,
            severities
        )
    else:
        cur.execute("""
            SELECT * FROM compliance_alerts
            ORDER BY timestamp DESC
            LIMIT 50
        """)

    rows = cur.fetchall()
    cur.close()

    for r in rows:
        if isinstance(r.get("affected_assets"), str):
            r["affected_assets"] = json.loads(r["affected_assets"])

    return rows

def fetch_market():
    data = {}
    for sym in ["AAPL", "MSFT", "GOOGL", "TSLA", "NVDA"]:
        raw = st.session_state.redis.get(f"market:{sym}:latest")
        if raw:
            data[sym] = json.loads(raw)
    return data

# -------------------------------------------------
# UI
# -------------------------------------------------
def sidebar():
    with st.sidebar:
        st.markdown("## 🛡️ Sentinel Control")

        st.session_state.severity_filter = st.multiselect(
            "Severity Filter",
            ["CRITICAL", "HIGH", "MEDIUM", "LOW"],
            default=["CRITICAL", "HIGH"]
        )

        st.session_state.model = {
            "GPT-4 Turbo": "gpt-4-turbo-preview",
            "GPT-4": "gpt-4",
            "Claude 3 Opus": "claude-3-opus-20240229",
        }[st.selectbox(
            "AI Model",
            ["GPT-4 Turbo", "GPT-4", "Claude 3 Opus"]
        )]

def render_dashboard():
    alerts = fetch_alerts()
    market = fetch_market()

    cols = st.columns(4)
    cols[0].metric("Total Alerts", len(alerts))
    cols[1].metric("Critical Alerts",
        sum(1 for a in alerts if a["severity"] == "CRITICAL"))
    cols[2].metric("Docs Indexed",
        st.session_state.vector.get_collection_size())
    cols[3].metric("Monitoring", "Active")

    st.markdown("### 📈 Market Snapshot")
    for sym, d in market.items():
        st.write(
            f"**{sym}** → ${d['price']} ({d['change_pct']}%) | Vol {d['volume']}"
        )

    st.markdown("### 🚨 Alerts")
    for a in alerts[:10]:
        st.error(
            f"[{a['severity']}] {a['alert_type']} — {a['message']}"
        )

def document_search():
    q = st.text_input("Search compliance documents")
    if q:
        res = st.session_state.vector.search(q)
        for r in res:
            st.markdown(f"""
**Score:** {r['score']:.3f}  
**Metadata:** `{r.get('metadata', {})}`  

{r['text'][:400]}…
---
""")

# -------------------------------------------------
# Main
# -------------------------------------------------
def main():
    init_state()
    init_connections()
    sidebar()

    st.title("🛡️ Live Wealth & Compliance Sentinel")

    t1, t2, t3 = st.tabs(["Dashboard", "Alerts", "Document Search"])

    with t1:
        render_dashboard()

    with t2:
        for a in fetch_alerts():
            st.write(a)

    with t3:
        document_search()

if __name__ == "__main__":
    main()
