import gzip
import json
from datetime import datetime
import pandas as pd
import boto3
from dotenv import load_dotenv
import os
from pandas import json_normalize
import tarfile
import tempfile
from pathlib import Path

load_dotenv()

#TODO: dodac typing
#TODO: dodac exception handling
#TODO: dodac logger
#TODO: w dagach zmienic zapisywanie z JSONU na parquet + dodaje scraperdetails

#TODO: stworzyc daga ktory merguje caly dzien do jednego parquet fila i uruchamia sie o 23.50

parquet_path = '/tmp/tmp.parquet'
original_path = '/app/rainbow_results/wzdluz-adriatyku_2025-01-16T01:10:27.613766.json.gz'

class RainbowOldTours:
    def __init__(self, archive_extension='tgz'):
        self.archive_extension = archive_extension

    def unpack_archive(self, extension='tgz'):
        pass

    def merge_days(self):
        pass


class RainbowOldTour:
    def __init__(self, full_path):
        self.full_path = full_path
        self.file_name = self.get_file_name(full_path)
        self.tour_name = self.get_tour_name()
        self.scraping_date = self.get_scraping_date()
        self.scraped_year = self.scraping_date.year
        self.scraped_month = self.scraping_date.month
        self.scraped_day = self.scraping_date.day
        self.scraped_time = self.get_scraped_time()
        self.minio_path = f"Rainbow/{self.scraped_year}/{self.scraped_month:02d}/{self.scraped_day:02d}/{self.tour_name}/{self.scraped_time}.parquet"

    def __str__(self):
        return (f"Tour name: {self.tour_name} \n"
                f"Scraped year {self.scraped_year} \n"
                f"Scraped month: {self.scraped_month:02d} \n"
                f"Scraped day: {self.scraped_day:02d} \n"
                f"Scraped time: {self.scraped_time} \n"
                f"Ready S3 path: {self.minio_path} \n")

    def get_file_name(self, full_path):
        return full_path.split('/')[-1]

    def get_scraping_date(self):
        date = self.file_name.split('_')[1].split('T')[0]
        return datetime.fromisoformat(date).date()

    def get_tour_name(self):
        return self.file_name.split('_')[0]

    def get_scraped_time(self):
        return self.file_name.split('T')[1].split('.')[0][:5] # parse string to have format HH:MM




    def transform_data(self):

        with gzip.open(self.full_path, "rt", encoding="utf-8") as f:
            try:
                data = json.load(f)
            except Exception as e:
                print(f"Error loading JSON from {self.full_path}: {e}")
                raise e

        scraper_details = {"ScraperDetails":
                               {"TourName": self.tour_name,
                                "ScrapedTS": f"{self.scraping_date} {self.scraped_time}",
                                "TourOffice": "Rainbow",
                                "version": "v1",
                                }
                           }
        data.update(scraper_details)

        df = pd.DataFrame([data])
        # df = json_normalize(data)
        df.to_parquet(parquet_path, engine="fastparquet", index=False)

        return parquet_path

    def save_on_s3(self):
        path_to_file = self.transform_data()

        s3 = boto3.client('s3',
                          aws_access_key_id= os.getenv('AWS_ACCESS_KEY_ID'),
                          aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
                          endpoint_url="https://minio.dev.ta.memleak.pl:443"
                          )

        s3.upload_file(
            Filename=path_to_file,
            Bucket="touristics",
            Key=self.minio_path
        )


def process_archives(base_dir: str, archive_file: str = None):
    exception_list = list()
    base_path = Path(base_dir)

    if archive_file:
        archives = [Path(archive_file)]
    else:
        archives = sorted(base_path.iterdir())

    for archive in archives:
        if archive.suffixes[-1] not in [".gz", ".tgz"]:
            print("UNEXPECTED FILE TYPE:", archive.name)
            continue

        print(f"{datetime.now()} === Przetwarzam archiwum: {archive.name} ===")
        with tempfile.TemporaryDirectory() as tmpdir:
            with tarfile.open(archive, "r:*") as tar:
                tar.extractall(tmpdir)

            for root, _, files in os.walk(tmpdir):
                for file in files:
                    # print("FILE NAME:", file)
                    full_path = Path(root) / file
                    # print("FULL PATH:", full_path)

                    obj = RainbowOldTour(full_path=str(full_path))
                    #print(obj)
                    try:
                        obj.save_on_s3()
                    except Exception as e:
                        print(f"Error saving {obj.minio_path} to S3: {e}")
                        exception_list.append(str(obj.tour_name))
                        continue
    print("ALL EXCePTIONS:", exception_list)


if __name__ == '__main__':
    # obj = RainbowOldTour(
    #     full_path=original_path
    # )
    # print(obj)
    # obj.save_on_s3()

    # process_archives("/app/rainbow_results/Rainbow")
    paths = [
        "/app/rainbow_results/Rainbow/2024-03-24.tar.gz",
        "/app/rainbow_results/Rainbow/2024-03-25.tar.gz",
        "/app/rainbow_results/Rainbow/2024-03-26.tar.gz",
        "/app/rainbow_results/Rainbow/2024-03-27.tar.gz",
        "/app/rainbow_results/Rainbow/2024-03-28.tar.gz",
        "/app/rainbow_results/Rainbow/2024-03-29.tar.gz",
        "/app/rainbow_results/Rainbow/2024-03-30.tar.gz",
    ]

    for path in paths:
        # process_archives("/app/rainbow_results/Rainbow", archive_file="/app/rainbow_results/Rainbow/2024-03-23.tar.gz")
        process_archives("/app/rainbow_results/Rainbow", archive_file=path)
