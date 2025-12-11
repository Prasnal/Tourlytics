import json
import logging
from datetime import datetime
import io
import pandas as pd
from airflow.sdk import task_group
from airflow.decorators import dag, task
from include.RainbowScraper import RainbowScraper
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

class NewRainbowParser:
    def __init__(self, raw_data):
        self.data = raw_data

    def parse_tour_data(self, tour_data):
        pass

    def parse_basic_tour(self, basic_tour):
        pass

    def parse_tour_details(self, details):
        pass

    def parse_tour_prices(self, prices):
        data_class = None
        return data_class



class RainbowS3Saver:
    def __init__(self, bucket_name: str ='touristics', aws_conn_id: str ='MINIO_MEMLEAK_3'):
        self.tour_operator = "Rainbow"
        self.bucket_name = bucket_name
        self.aws_conn_id = aws_conn_id

    @staticmethod
    def prepare_data(tour_data) -> str:
        return json.dumps(tour_data)

    def create_s3_path(self, tour_data: dict, ti, extension) -> str:
        task_time = ti.start_date.strftime("%H:%M")
        tour_name = tour_data["ScraperDetails"]["TourName"]  #tour_data["TourDetails"]["BazoweInformacje"]["OfertaUrlNoParams"].split('/')[1] #TODO: parser class?
        day = datetime.today().day
        month = datetime.today().month
        year = datetime.today().year
        s3_path = f"{self.tour_operator}/{year}/{month:02d}/{day:02d}/{tour_name}/{task_time}.{extension}"

        return s3_path

    def save_on_s3(self, tour_data, ti=None, s3_path=None, data_type="parquet") -> None:
        hook = S3Hook(aws_conn_id=self.aws_conn_id)

        print("url:", hook.get_conn().meta.endpoint_url)
        # print("secrets", hook.get_conn()._request_signer._credentails.access_key)
        if ti:
            s3_path = self.create_s3_path(tour_data, ti, extension=data_type)

        if data_type == "parquet":

            df = pd.DataFrame([tour_data])
            buffer = io.BytesIO()
            df.to_parquet(buffer, engine="fastparquet", index=False)
            buffer.seek(0)

            hook.load_bytes(
                bucket_name=self.bucket_name,
                bytes_data=buffer.getvalue(),
                key=s3_path,
                replace=True
            )

        elif data_type == "json":
            hook.load_string(
                bucket_name=self.bucket_name,
                string_data=self.prepare_data(tour_data),
                key=s3_path,
                replace=True
            )


@dag(
    schedule="6 * * * *",
    catchup=False,
    doc_md=__doc__,
    default_args={"retries": 0, "retry_delay": 30, "retry_exponential_backoff": True},
    tags=["rainbow"],
    max_active_tasks=20,
    max_active_runs=1,
)
def download_tours_rainbow():

    @task(
        #outlets=[Asset("current_astronauts")]
    )
    def get_all_guided_tours(**context) -> list[dict]: #download and save to S3 bucket
        try:
            rs = RainbowScraper()
            results = rs.get_all_tours(limit=1000)[:5]
            logging.info(f"Results: {results}")
            logging.info(f"Tour amount: {len(results)}")  #726
        except Exception:
            print("Problem with scraping guided tours.")
        return results

    @task_group
    def get_tour_details_group(tour_data):

        @task
        def get_tour_details(tour):
            rs = RainbowScraper()
            tour_details = rs.get_tour_details(tour)
            return tour_details

        @task(priority_weight=2)
        def get_tour_prices(tour_details: dict):
            rs = RainbowScraper()
            tour_prices = rs.get_prices(tour_details)
            return tour_prices


        @task(priority_weight=3)
        def save_tour_in_s3(tour, tour_details, tour_prices, ti=None):
            print("merge details")
            scraper_details = {"TourName": tour_details["BazoweInformacje"]["OfertaUrlNoParams"].split('/')[1], #TODO: add exception
                                    "ScrapedTS": ti.start_date.strftime("%Y-%m-%d %H:%M"),
                                    "TourOffice": "Rainbow",
                                    "version": "v2",
                                    } #TODO: the tourname shouldn't be extracted here, as it can lead to failure in file saving

            tour_data = {
                "ScraperDetails": scraper_details,
                "BasicTourInfo": tour,
                "TourDetails": tour_details,
                "Prices": tour_prices
            }

            RainbowS3Saver().save_on_s3(tour_data, ti=ti)

        details = get_tour_details(tour_data)
        prices = get_tour_prices(details)
        save_tour_in_s3(tour_data, details, prices)

    tours_list = get_all_guided_tours()
    get_tour_details_group.expand(tour_data=tours_list)

download_tours_rainbow()