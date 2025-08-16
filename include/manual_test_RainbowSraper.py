import logging

from include.RainbowScraper import RainbowScraper

if __name__ == '__main__':
    rs = RainbowScraper()
    results = rs.get_all_tours(limit=1000)
    # logging.info(f"Results: {results}")
    # logging.info(f"Tour amount: {len(results)}") #726


    details = rs.get_tour_details(results[0])
    prices = rs.get_prices(details)

    merged = {
        "Tour": results[0],
        "TourDetails": details,
        "Prices": prices

    }
    logging.info(f"merged: {merged}")
    # print("DETAILS:", details)