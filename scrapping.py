import os

import logging
import requests
import pandas as pd
import time
from pyproj import Transformer
from datetime import datetime
class Scraper:
    def __init__(self):
        self._backup_path = "warsaw_backup.csv"
        self._final_path = "warsaw_final.csv"
        self._headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Referer": "https://mapy.geoportal.gov.pl/iMapLite/KMZBPublic.html"
        }

        self._comp_id = "4028e4e54e6ceb84014e6ced4d1c0000"
        self._layer_id = "4028e4e54e6ceb84014e6ced4d230001"
        self._url = f"https://mapy.geoportal.gov.pl/iMapLite/imlDataService/service/data/clust/get/{self._comp_id}/{self._layer_id}"

    def fetch_warsaw_detailed(self):
        session = requests.Session()
        transformer = Transformer.from_crs("EPSG:2180", "EPSG:4326", always_xy=True)

        all_data = []
        dt = datetime(2016, 1, 1)
        if os.path.exists(self._backup_path):
            df = pd.read_csv(self._backup_path, usecols=['date'])
            dt = pd.to_datetime(df['date']).max()
        ts_start = int(dt.timestamp() * 1000)
        ts_end = int(time.time() * 1000)

        raw_filter = f"('Data modyfikacji'>={ts_start})AND('Data modyfikacji'<={ts_end})"
        x_start, x_end = 615000, 655000
        y_start, y_end = 470000, 510000
        step = 500
        for x in range(x_start, x_end, step):
            for y in range(y_start, y_end, step):
                bbox = f"{x},{y},{x+step},{y+step}"

                params = {
                    "bbox": bbox,
                    "s": "1",
                    "gridSize": "0",
                    "filtr": raw_filter,
                    "f": "json"
                }

                try:
                    response = session.get(self._url, params=params, headers=self._headers, timeout=15)
                    data = response.json()

                    features = data.get('features', [])
                    for f in features:
                        attr = f['attributes']
                        geom = f['geometry']
                        lon, lat = transformer.transform(geom['x'], geom['y'])

                        all_data.append({
                            'object_id': attr.get('OBJECTID'),
                            'lat': lat,
                            'lon': lon,
                            'category': attr.get('Typ'),
                            'status': attr.get('Status'),
                            'date': pd.to_datetime(attr.get('Data zdarzenia'), unit='ms')
                        })

                    logging.info(f"BBOX {x},{y}: Founded {len(features)} points.")
                    time.sleep(0.2)

                except Exception as e:
                    logging.error(f"Error in sector {bbox}: {e}")
            if all_data:
                df_chunk = pd.DataFrame(all_data)
                df_chunk.to_csv(self._backup_path, mode='a',
                                header=not os.path.exists(self._backup_path),
                                index=False, encoding='utf-8-sig')
                logging.info(f"Path X={x} has been saved to the backup file")
            all_data = []
        if os.path.exists(self._backup_path):
            df = pd.read_csv(self._backup_path)
            df = df.drop_duplicates(subset=['object_id'], keep='last')
            df.to_csv(self._final_path, mode='w', header=True, index=False, encoding='utf-8-sig')
        else:
            logging.warning("Can't find warsaw_backup.csv")

if __name__ == "__main__":
    scrapper = Scraper()
    scrapper.fetch_warsaw_detailed()