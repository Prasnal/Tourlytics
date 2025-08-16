import logging
import requests
from time import sleep
from typing import List, Dict, Any, Optional

logging.basicConfig(level=logging.DEBUG)

class RainbowScraper:

    BASE_URL = "https://r.pl/api"

    def __init__(self, birthdates: Optional[List[str]] = None):
        self.birthdates = birthdates or ["1993-01-01", "1993-01-01"]

    def _post(self, endpoint: str, json_data: dict) -> dict:
        url = f"{self.BASE_URL}/{endpoint}"
        logging.debug(f"Sending POST request to {url} with payload: {json_data}")
        try:
            response = requests.post(url, json=json_data, timeout=10)
            logging.debug(f"Received response status: {response.status_code}")
            logging.debug(f"Response body: {response.text[:500]}...")
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            logging.error(f"Request to {endpoint} failed: {e}")
            raise e
        except ValueError as e:
            logging.error(f"Invalid JSON response from {endpoint}")
            raise e

    def get_tour_details(self, tour: dict) -> dict:
        data = {
            "Parametry": [
                tour
            ],
            "CzyCenaZaOsobe": True,
            # "DatyUrodzenia": self.birthdates,
            # "LiczbaPokoi": 1,
            "Route": "/szukaj",
        }

        response = self._post("bloczki/v5.0/pobierz-bloczki", data)
        return response[0] if isinstance(response, list) and response else {}

    def get_prices(self, tour_details: dict) -> dict:

        json_data = {
            "ProduktUrl": self._get_product_url(tour_details),
            "HotelUrl": self._get_hotel_url(tour_details),
            "DatyUrodzenia": ['1995-01-01', '1995-01-01'],
            "LiczbaPokoi": 1,
            "UnikalnyKluczOferty": tour_details.get("UnikalnyKluczOferty")
        }

        return self._post("wyszukiwarka/v5.0/wyszukaj-kalkulator", json_data)

    def get_all_tours(self, tour_type: str = "objazd", limit: int = 10) -> List[dict]:
        results = []
        page = 1

        while True:
            response = self._get_tours_list(tour_type, page, limit)
            tours = response.get("Wynik", [])
            if not tours:
                break
            results.extend(tours)
            page += 1
            sleep(1) # To avoid hitting the server too hard

        return results

    @staticmethod
    def _get_product_url(tour_details: dict) -> str:
        try:
            parts = tour_details["BazoweInformacje"]["OfertaUrlNoParams"].split("/")
            return parts[1] if len(parts) > 1 else ""
        except (KeyError, AttributeError):
            return ""

    @staticmethod
    def _get_hotel_url(tour_details: dict) -> str:
        try:
            parts = tour_details["BazoweInformacje"]["OfertaUrlNoParams"].split("/")
            return parts[2] if len(parts) > 2 else ""
        except (KeyError, AttributeError):
            return ""


    def _get_tours_list(self, tour_type: str, page: int, limit: int) -> dict:
        json_data = {
            "Sortowanie": "cena-asc",
            "CzyWeekendowka": False,
            "OfertySortowanie": None,
            "PowrotNaInneLotnisko": False,
            "Strona": page,
            "Limit": limit,
            "Atrybuty": {
                "TypyWyjazdu": [tour_type],
                "Lokalizacje_HoteloProdukt": [],
                "Miasta": [],
                "DlugoscPobytu": ["*-*"],
                "Cena": ["avg"],
                "OcenaKlientow": ["*-*"]
            },
            "DatyUrodzenia": self.birthdates,
            "LiczbaPokoi": 1
        }
        return self._post("wyszukiwarka/v5.0/wyszukaj", json_data)