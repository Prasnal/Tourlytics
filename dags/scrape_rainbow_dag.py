import logging

from airflow.sdk import task_group
from airflow.decorators import dag, task
from include.RainbowScraper import RainbowScraper

#TODO: save xcoms on S3

@dag(
    # start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    doc_md=__doc__,
    default_args={"retries": 3, "retry_delay": 30},
    tags=["rainbow"],
)
def download_tours_rainbow():
    @task(
        #outlets=[Asset("current_astronauts")]
    )
    def get_all_guided_tours(**context) -> list[dict]: #download and save to S3 bucket
        try:
            rs = RainbowScraper()
            results = rs.get_all_tours(limit=1000)[0:6]
            logging.info(f"Results: {results}")
            logging.info(f"Tour amount: {len(results)}")  #726
        except Exception:
            print("Problem with scraping guided tours.")
        return results

    @task_group
    def get_tour_details_group(tour):

        @task
        def get_tour_details(tour):
            rs = RainbowScraper()
            tour_details = rs.get_tour_details(tour)
            print("TOUR DETAILS:", tour_details)
            return tour_details

        @task
        def get_tour_prices(tour_details: dict):
            rs = RainbowScraper()
            tour_prices = rs.get_prices(tour_details)
            return tour_prices


        @task
        def save_tour_in_s3(tour, tour_details, tour_prices):
            merged_tour_details = {
                "Tour": tour,
                "TourDetails": tour_details,
                "Prices": tour_prices
            }

            #TODO: save on S3
            s3_path = "s3://ToursScraper/Rainbow/2025/08/09/tour_A/timestamp.yaml"
            # minio.dev.ta.memleak.pl/

            return merged_tour_details

        tour_details = get_tour_details(tour)
        tour_prices = get_tour_prices(tour_details)
        save_tour_in_s3(tour, tour_details, tour_prices)

    tours_list = get_all_guided_tours()
    get_tour_details_group.expand(tour=tours_list)

# Instantiate the DAG
download_tours_rainbow()
