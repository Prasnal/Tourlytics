import streamlit as st
import pandas as pd
from duck_test import connect_to_duckdb
import datetime
import duckdb
import altair as alt
import json

def prepare_duckdb(duckdb_conn):
    duckdb_conn.sql("""
        create table if not exists MERGED_15_03 as
        SELECT *
        FROM parquet_scan('s3://touristics/Rainbow/merged/2024-03-15.parquet')
    """)

@st.cache_resource(ttl=datetime.timedelta(hours=1), max_entries=2)
def get_duckdb_memory(session_id):
    duckdb_conn = connect_to_duckdb()
    prepare_duckdb(duckdb_conn=duckdb_conn)

    return duckdb_conn

st.title("Podgląd tabeli MERGED_15_03")

duckdb_conn = get_duckdb_memory(session_id="test_session")

tour_names = duckdb_conn.sql("SELECT DISTINCT ScraperDetails.TourName FROM MERGED_15_03").df()
countries = duckdb_conn.sql("SELECT DISTINCT TourDetails.BazoweInformacje.Panstwa FROM MERGED_15_03").df()
needed_data = duckdb_conn.sql("SELECT Prices.Terminy, Prices.Wybrana.Cena, TourDetails.BazoweInformacje.Panstwa, TourDetails.BazoweInformacje.OfertaNazwa, ScraperDetails.ScrapedTS FROM MERGED_15_03").df()
all_terms = duckdb_conn.sql("SELECT Prices.Terminy FROM MERGED_15_03").df()
df = duckdb_conn.sql("SELECT DISTINCT ScraperDetails FROM MERGED_15_03").df()

# print(all_terms)
df["Terminy"] = all_terms["Terminy"].apply(
    lambda x: json.loads(x) if isinstance(x, str) else x
)
s=set()
for terms in df["Terminy"]:
    if terms:
        for term in terms:
            print(term["Dlugosc"])
            s.add(term["Dlugosc"])


# terms_len = [term["Dlugosc"] for term in all_terms]
# print("TERMS LEN:", terms_len)
#
# st.dataframe(needed_data)
#
# parts = needed_data["ScrapedTS"].astype(str).str.extract(r"(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2} (\d{2}:\d{2})")
#
# needed_data["ScrapedTS_clean"] = pd.to_datetime(
#     parts[0] + " " + parts[1],
#     format="%Y-%m-%d %H:%M"
# )
#
# all_offers = sorted(needed_data["OfertaNazwa"].dropna().unique())
# selected_offer = st.selectbox("Wybierz wycieczkę:", all_offers)
# filtered = needed_data[needed_data["OfertaNazwa"] == selected_offer]
#
# # all_lengths = sorted(needed_data["Dlugosc"].dropna().unique())
# # selected_length = st.selectbox("Wybierz długość wyjazdu (dni):", all_lengths)
# # filtered = filtered[filtered["Dlugosc"] == selected_length]
# #
selected_length = st.selectbox("Wybierz długość wyjazdu (dni):", s)
# filtered = filtered[filtered["Dlugosc"] == selected_length]
#
#
# st.write(f"**Historia cen dla oferty:** {selected_offer}")
# st.dataframe(filtered[["ScrapedTS_clean", "Cena"]])
#
# chart = (
#     alt.Chart(filtered)
#     .mark_point(size=50)
#     .encode(
#         x="ScrapedTS_clean:T",
#         y="Cena:Q",
#         tooltip=["ScrapedTS_clean", "Cena"]
#     )
#     .interactive()
# )
#
# st.altair_chart(chart, use_container_width=True)
