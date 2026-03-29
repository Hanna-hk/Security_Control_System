import os

import logging
import requests
import pandas as pd
import glob
import time
from pyproj import Transformer
from datetime import datetime
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
class Scraper:
    def __init__(self):
        if not os.path.exists("data"):
            os.makedirs("data")
        self._backup_path = "data/warsaw_KMZB_backup_"
        self._headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Referer": "https://mapy.geoportal.gov.pl/iMapLite/KMZBPublic.html"
        }

        self._comp_id = "4028e4e54e6ceb84014e6ced4d1c0000"
        self._layer_id = "4028e4e54e6ceb84014e6ced4d230001"
        self._url = f"https://mapy.geoportal.gov.pl/iMapLite/imlDataService/service/data/clust/get/{self._comp_id}/{self._layer_id}"

    def _save_data(self, df, file):
        df['year'] = df['incident_date'].dt.year.fillna(0).astype(int)
        for year, group in df.groupby('year'):
            year_path = f"{file}{year}.parquet"

            if os.path.exists(year_path):
                existing_df = pd.read_parquet(year_path)
                combined_df = pd.concat([existing_df, group]).drop_duplicates(subset=['object_id'], keep='last')
                combined_df.to_parquet(year_path, index=False)
            else:
                group.to_parquet(year_path, index=False)
            logging.info(f"Path year={year} has been saved to the backup file")


    def _get_latest_date(self):
        dt = datetime(2016, 1, 1)
        files = glob.glob(f"{self._backup_path}*.parquet")
        if not files:
            return dt

        all_max_dates = []
        for f in files:
            df_temp = pd.read_parquet(f, columns=['incident_date'])
            if not df_temp.empty:
                all_max_dates.append(pd.to_datetime(df_temp['incident_date']).max())
        return max(all_max_dates) if all_max_dates else datetime(2016, 1, 1)

    def fetch_warsaw_detailed(self):
        session = requests.Session()
        transformer = Transformer.from_crs("EPSG:2180", "EPSG:4326", always_xy=True)
        current_session_date = pd.Timestamp.now()

        all_data = []
        dt = self._get_latest_date()
        ts_start = int(dt.timestamp() * 1000)
        ts_end = int(time.time() * 1000)

        raw_filter = f"('Data modyfikacji'>={ts_start})AND('Data modyfikacji'<={ts_end})"
        x_start, x_end = 615000, 655000
        y_start, y_end = 470000, 510000
        step = 700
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
                        raw_date = attr.get('Data zdarzenia')
                        is_synthetic = False

                        if raw_date is None:
                            raw_date = attr.get('Data utworzenia') or attr.get('Data modyfikacji')
                            is_synthetic = True

                        if raw_date is None:
                            best_dt = current_session_date
                            is_synthetic = True
                        else:
                            best_dt = pd.to_datetime(raw_date, unit='ms')
                        all_data.append({
                            'object_id': attr.get('OBJECTID'),
                            'lat': lat,
                            'lon': lon,
                            'category': attr.get('Typ'),
                            'status': attr.get('Status'),
                            'time_of_day': attr.get('Pora dnia'),
                            'week_days': attr.get('Dni tygodnia'),
                            'collection_date': current_session_date,
                            'incident_date': best_dt,
                            'is_synthetic_date': is_synthetic,
                            'incident_type': attr.get('Typ'),
                            'teryt': attr.get('TERYT'),
                        })

                    logging.info(f"BBOX {x},{y}: Founded {len(features)} points.")
                    time.sleep(0.2)

                except Exception as e:
                    logging.error(f"Error in sector {bbox}: {e}")
            if all_data:
                df_chunk = pd.DataFrame(all_data)
                self._save_data(df_chunk, self._backup_path)
            all_data = []

if __name__ == "__main__":
    scrapper = Scraper()
    scrapper.fetch_warsaw_detailed()