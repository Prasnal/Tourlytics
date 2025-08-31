#TODO: create daily dag that runs at 23.50 and merges all parquet files from that day to one parquet file
import logging
from datetime import datetime
from airflow.decorators import dag, task
import dotenv
import duckdb
from airflow.providers.amazon.aws.operators.s3 import S3FileTransformOperator

dotenv.load_dotenv()


@dag(
    schedule="50 23 * * *",
    catchup=True,
    start_date=datetime(2024, 3, 15),
    end_date=datetime(2024, 3, 16),
    doc_md=__doc__,
    default_args={"retries": 0},
    tags=["rainbow"],
    max_active_tasks=2,
    max_active_runs=1, #TODO: change later
)
def merge_tours():

    @task()
    def create_paths(**context) -> dict: #download and save to S3 bucket
        ds = context['logical_date'].strftime("%Y/%m/%d")
        ds_for_saved = context['logical_date'].strftime("%Y-%m-%d")
        save_path = f"s3://touristics/Rainbow/merged/{ds_for_saved}.parquet"

        return {"load_path":f"s3://touristics/Rainbow/{ds}", "save_path":save_path}

    @task()
    def merge_and_save(paths: dict):
        #TODO: import connection from elsewhere
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("SET s3_region='us-east-1';")
        con.execute("SET s3_url_style='path';")
        con.execute("SET s3_endpoint='minio.dev.ta.memleak.pl:443';")

        load_path = paths["load_path"]
        save_path = paths["save_path"]
        con.execute(f"""COPY (
                SELECT *
                FROM parquet_scan('{load_path}/**/*.parquet')
            ) TO '{save_path}'
            (FORMAT 'parquet');""")
        logging.info(f"Merged files from {load_path}/**/*.parquet and saved to {save_path}")
        
    @task()
    def tar_transformed_files(paths: dict):
        load_path = paths["load_path"]
        destination_path = 'touristics/Rainbow/2024/06/'
        print("LOAD PATH:", load_path)

    paths = create_paths()
    merge_and_save(paths) >> tar_transformed_files(paths)

merge_tours_dag = merge_tours()


        