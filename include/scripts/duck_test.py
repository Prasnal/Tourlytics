import duckdb
import dotenv
import os

dotenv.load_dotenv()

def connect_to_duckdb():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    con.execute("SET s3_url_style='path';")
    con.execute("SET s3_endpoint='minio.dev.ta.memleak.pl:443';")
    return con

# con.execute(f"""COPY (
#         SELECT *
#         FROM parquet_scan('s3://touristics/Rainbow/2024/03/15/*/*.parquet')
#     ) TO 's3://touristics/Rainbow/merged/test.parquet'
#     (FORMAT 'parquet');""")

