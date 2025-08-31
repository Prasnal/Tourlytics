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

# ----------------------
# APLIKACJA
# ----------------------
st.title("Podgląd tabeli MERGED_15_03")

duckdb_conn = get_duckdb_memory(session_id="test_session")

needed_data = duckdb_conn.sql("""
    SELECT Prices.Terminy,
           Prices.Wybrana.Cena,
           TourDetails.BazoweInformacje.Panstwa,
           TourDetails.BazoweInformacje.OfertaNazwa,
           ScraperDetails.ScrapedTS
    FROM MERGED_15_03
""").df()

# ---- Rozpakowanie Terminy ----
records = []
for _, row in needed_data.iterrows():
    oferta = row["OfertaNazwa"]
    scraped_ts = str(row["ScrapedTS"])  # dziwny format daty
    panstwo = row["Panstwa"]

    terminy = row["Terminy"]
    if isinstance(terminy, str):
        terminy = json.loads(terminy)

    if terminy:
        for blok in terminy:  # każdy "Dlugosc"
            dlugosc = blok.get("Dlugosc")
            for t in blok.get("Terminy", []):
                records.append({
                    "OfertaNazwa": oferta,
                    "Panstwo": panstwo,
                    "ScrapedTS": scraped_ts,
                    "Dlugosc": dlugosc,
                    "TerminStart": t.get("Termin"),
                    "TerminEnd": t.get("DataKoniec"),
                    "Cena": t.get("Cena"),
                    "CenaZaOsobe": t.get("CenaZaOsobe"),
                    "CzyAktywna": t.get("CzyAktywna"),
                    "CzyPotwierdzony": t.get("CzyPotwierdzony")
                })

df_terms = pd.DataFrame(records)

# ---- Parsing ScrapedTS ----
parts = df_terms["ScrapedTS"].astype(str).str.extract(
    r"(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2} (\d{2}:\d{2})"
)
df_terms["ScrapedTS_clean"] = pd.to_datetime(
    parts[0] + " " + parts[1],
    format="%Y-%m-%d %H:%M"
)

df_terms["TerminStart"] = pd.to_datetime(df_terms["TerminStart"])
df_terms["TerminEnd"] = pd.to_datetime(df_terms["TerminEnd"])

# ----------------------
# STREAMLIT UI
# ----------------------
all_offers = sorted(df_terms["OfertaNazwa"].dropna().unique())
selected_offer = st.selectbox("Wybierz wycieczkę:", all_offers)

filtered = df_terms[df_terms["OfertaNazwa"] == selected_offer]

# wybór długości
all_lengths = sorted(filtered["Dlugosc"].dropna().unique())
selected_length = st.selectbox("Wybierz długość wyjazdu (dni):", all_lengths)

filtered = filtered[filtered["Dlugosc"] == selected_length]

st.write(f"**Historia cen dla oferty:** {selected_offer}, długość {selected_length} dni")
st.dataframe(filtered[["ScrapedTS_clean", "TerminStart", "Cena", "CenaZaOsobe"]])

# ---- Wykres ----
chart = (
    alt.Chart(filtered)
    .mark_line(point=True)
    .encode(
        x="ScrapedTS_clean:T",
        y="Cena:Q",
        color="TerminStart:N",   # różne kolory dla terminów
        tooltip=["ScrapedTS_clean", "TerminStart", "Cena", "CenaZaOsobe"]
    )
    .interactive()
)

st.altair_chart(chart, use_container_width=True)
