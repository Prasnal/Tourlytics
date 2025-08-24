import duckdb
import dotenv
import os

dotenv.load_dotenv()

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_region='us-east-1';")
con.execute("SET s3_url_style='path';")
con.execute("SET s3_endpoint='minio.dev.ta.memleak.pl:443';")

con.execute(f"""COPY (
        SELECT *
        FROM parquet_scan('s3://touristics/Rainbow/2024/03/15/*/*.parquet')
    ) TO 's3://touristics/Rainbow/merged/test.parquet'
    (FORMAT 'parquet');""")

