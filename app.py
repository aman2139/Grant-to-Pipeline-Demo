"""Streamlit dashboard: ranked SVPP accounts, account detail drawer, push-to-HubSpot."""
import csv
from pathlib import Path

import pandas as pd
import streamlit as st

DATA_DIR = Path(__file__).parent / "data"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
MATCHES_CSV = DATA_DIR / "matches.csv"
REVIEW_QUEUE_CSV = DATA_DIR / "review_queue.csv"
ENRICHMENT_LOG_CSV = DATA_DIR / "enrichment_log.csv"
SCORED_CSV = DATA_DIR / "scored.csv"

st.set_page_config(page_title="Grant-to-Pipeline", layout="wide")
st.title("SVPP Grant-to-Pipeline")

if not SCORED_CSV.exists():
    st.error("data/scored.csv not found. Run parse_awards.py -> nces.py -> match.py -> enrich.py -> score.py first.")
    st.stop()

df = pd.read_csv(SCORED_CSV)
df["total_score"] = pd.to_numeric(df["total_score"], errors="coerce")
df = df.sort_values("total_score", ascending=False).reset_index(drop=True)

# --- metrics panel ---
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Accounts scored", len(df))
col2.metric("Avg signal score", f"{df['total_score'].mean():.1f}")
col3.metric("Total grant $", f"${pd.to_numeric(df['award_amount'], errors='coerce').sum():,.0f}")

if MATCHES_CSV.exists() and GRANTEES_CSV.exists():
    total_grantees = sum(1 for _ in open(GRANTEES_CSV)) - 1
    matched = sum(1 for _ in open(MATCHES_CSV)) - 1
    col4.metric("Match rate", f"{matched / total_grantees:.0%}" if total_grantees else "n/a")
else:
    col4.metric("Match rate", "n/a")

if ENRICHMENT_LOG_CSV.exists():
    log_df = pd.read_csv(ENRICHMENT_LOG_CSV)
    col5.metric("Enrichment cost", f"${log_df['cost_usd'].sum():.2f}")
else:
    col5.metric("Enrichment cost", "n/a")

if REVIEW_QUEUE_CSV.exists():
    review_count = sum(1 for _ in open(REVIEW_QUEUE_CSV)) - 1
    st.caption(f"{review_count} rows sitting in the review queue (data/review_queue.csv)")

st.divider()

# --- ranked table ---
display_cols = ["recipient", "matched_district_name", "state", "award_amount",
                 "total_score", "product_wedge"]
display_cols = [c for c in display_cols if c in df.columns]
st.subheader("Ranked accounts")
selected = st.dataframe(
    df[display_cols],
    use_container_width=True,
    hide_index=True,
    on_select="rerun",
    selection_mode="single-row",
)

st.divider()

# --- account drawer ---
st.subheader("Account detail")
row_idx = selected["selection"]["rows"][0] if selected["selection"]["rows"] else 0
account = df.iloc[row_idx]
name = account.get("matched_district_name") or account["recipient"]

st.markdown(f"### {name} ({account['state']})")
left, right = st.columns([2, 1])

with left:
    st.markdown(f"**Why now:** {account.get('why_now', '')}")
    st.markdown(f"**Product wedge:** {account.get('product_wedge', '')}")
    st.markdown(f"**Score:** {account.get('total_score')} "
                f"(timing {account.get('timing_score')} / fit {account.get('fit_score')} / "
                f"intent {account.get('intent_score')})")
    st.markdown("**Safety contact:** " + str(account.get("safety_contact") or "unknown"))
    st.markdown("**Vendor mentions:** " + str(account.get("vendor_mentions") or "none found"))
    st.markdown("**Incidents:** " + str(account.get("incidents") or "none found"))
    st.markdown("**Open RFPs:** " + str(account.get("rfps") or "none found"))

    sources = str(account.get("sources") or "")
    if sources:
        st.markdown("**Sources:**")
        for url in sources.split(";"):
            url = url.strip()
            if url:
                st.markdown(f"- [{url}]({url})")

with right:
    st.markdown("**Draft email**")
    st.text_area("", value=account.get("draft_email", ""), height=300, label_visibility="collapsed")

    if st.button("Push to HubSpot", type="primary"):
        try:
            import push
            partners = push.load_partners()
            routed_to = push.route(account.to_dict(), partners)
            push.ensure_custom_properties()
            company_id = push.upsert_company(account.to_dict(), routed_to)
            push.create_followup_task(company_id, account.to_dict(), routed_to)
            if float(account["total_score"]) >= push.SLACK_ALERT_THRESHOLD:
                push.alert_slack(account.to_dict(), routed_to)
            st.success(f"Pushed to HubSpot -> routed to {routed_to}")
        except Exception as e:
            st.error(f"Push failed: {e}")
