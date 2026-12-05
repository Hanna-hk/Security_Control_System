import glob, json, logging, os, time
from datetime import timedelta

import pandas as pd
import requests
from pyproj import Transformer

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


class Scraper:
    """KMZB ingestion: grid-based, incremental, and resilient to failures.

    Key differences from the original version:
      * failed grid squares are retried, and the watermark only advances if none failed;
      * watermark = "Data modyfikacji" (the same field the API filters on), with a safety overlap;
      * HTTP status and JSON payload are validated, with backoff on 429/5xx;
      * the three dates are stored separately; junk values (e.g. year 2001) become NaT
        instead of passing as real dates;
      * partitioned by the year of created_at, which never changes, so a record
        cannot end up in two files;
      * non-Warsaw records are kept but flagged with in_warsaw instead of being dropped.
    """
    MIN_VALID_DATE = pd.Timestamp("2005-01-01")   # anything earlier is treated as a placeholder value
    WARSAW_TERYT_PREFIX = "1465"                  # verify with value_counts(teryt), see the QA cell

    def __init__(self, data_dir="data", step=700, sleep=0.2, overlap_days=1, max_retries=4):
        os.makedirs(data_dir, exist_ok=True)
        self._backup_path = f"{data_dir}/warsaw_KMZB_backup_"
        self._state_path = f"{data_dir}/kmzb_state.json"
        self._step, self._sleep, self._overlap = step, sleep, timedelta(days=overlap_days)
        self._max_retries = max_retries
        self._headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Referer": "https://mapy.geoportal.gov.pl/iMapLite/KMZBPublic.html",
        }
        comp_id = "4028e4e54e6ceb84014e6ced4d1c0000"
        layer_id = "4028e4e54e6ceb84014e6ced4d230001"
        self._url = f"https://mapy.geoportal.gov.pl/iMapLite/imlDataService/service/data/clust/get/{comp_id}/{layer_id}"

    # ---------- dates ----------
    def _to_dt(self, ms):
        """Epoch milliseconds -> Timestamp, or NaT for None, garbage, placeholder (e.g. 2001) and future values."""
        if ms is None:
            return pd.NaT
        try:
            d = pd.to_datetime(ms, unit="ms")
        except Exception:
            return pd.NaT
        if d < self.MIN_VALID_DATE or d > pd.Timestamp.now() + pd.Timedelta(days=1):
            return pd.NaT
        return d

    # ---------- watermark ----------
    def _get_watermark(self):
        """Last fully successful run time; falls back to max modified_at on disk, then to 2016-01-01."""
        if os.path.exists(self._state_path):
            with open(self._state_path) as f:
                return pd.to_datetime(json.load(f)["watermark_ms"], unit="ms")
        maxima = []
        for f in glob.glob(f"{self._backup_path}*.parquet"):
            cols = pd.read_parquet(f).columns
            if "modified_at" in cols:
                m = pd.read_parquet(f, columns=["modified_at"])["modified_at"].max()
                if pd.notna(m):
                    maxima.append(m)
        return max(maxima) if maxima else pd.Timestamp(2016, 1, 1)

    def _set_watermark(self, ts_ms):
        with open(self._state_path, "w") as f:
            json.dump({"watermark_ms": int(ts_ms)}, f)

    # ---------- network ----------
    def _fetch_square(self, session, bbox, raw_filter):
        """Return the features of one grid square. Raises if all retries fail."""
        params = {"bbox": bbox, "s": "1", "gridSize": "0", "filtr": raw_filter, "f": "json"}
        last = None
        for attempt in range(self._max_retries):
            try:
                r = session.get(self._url, params=params, headers=self._headers, timeout=15)
                if r.status_code in (429, 500, 502, 503, 504):
                    last = f"HTTP {r.status_code}"
                elif r.status_code != 200:
                    raise RuntimeError(f"HTTP {r.status_code}")
                else:
                    data = r.json()
                    if isinstance(data, dict) and "error" not in data:
                        return data.get("features", [])
                    last = f"bad payload: {str(data)[:100]}"
            except (requests.RequestException, ValueError) as e:
                last = repr(e)
            time.sleep(2 ** attempt)
        raise RuntimeError(f"{bbox}: {last}")

    # ---------- parsing ----------
    def _parse(self, features, transformer, collection_date):
        rows = []
        for f in features:
            a, g = f["attributes"], f["geometry"]
            lon, lat = transformer.transform(g["x"], g["y"])
            event = self._to_dt(a.get("Data zdarzenia"))
            created = self._to_dt(a.get("Data utworzenia"))
            modified = self._to_dt(a.get("Data modyfikacji"))
            incident = event if pd.notna(event) else created        # fall back to creation date (median lag ~3 min)
            teryt = a.get("TERYT")
            rows.append({
                "object_id": a.get("OBJECTID"), "lat": lat, "lon": lon,
                "category": a.get("Typ"), "status": a.get("Status"), "teryt": teryt,
                "time_of_day": a.get("Pora dnia"), "week_days": a.get("Dni tygodnia"),
                "event_date": event, "created_at": created, "modified_at": modified,
                "incident_date": incident,
                "is_synthetic_date": pd.isna(event),
                "in_warsaw": str(teryt).startswith(self.WARSAW_TERYT_PREFIX) if teryt is not None else None,
                "collection_date": collection_date,
            })
        return rows

    # ---------- storage ----------
    def _save_data(self, df):
        """Upsert by object_id. Partition = year of created_at (immutable, so no cross-file duplicates)."""
        df = df.copy()
        key = df["created_at"].fillna(df["modified_at"])
        no_key = key.isna()
        if no_key.any():
            logging.warning(f"Skipped {int(no_key.sum())} records with neither created_at nor modified_at")
        df = df[~no_key]
        df["year"] = key[~no_key].dt.year.astype(int)

        for year, group in df.groupby("year"):
            path = f"{self._backup_path}{year}.parquet"
            if os.path.exists(path):
                group = pd.concat([pd.read_parquet(path), group])
            group = (group.sort_values("modified_at", na_position="first")
                          .drop_duplicates("object_id", keep="last"))
            tmp = path + ".tmp"
            group.to_parquet(tmp, index=False)
            os.replace(tmp, path)                      # atomic write: a crash cannot leave a corrupt file
            logging.info(f"year={year}: {len(group)} records in file")

    # ---------- main loop ----------
    def fetch_warsaw_detailed(self, session=None, retry_rounds=2, x_range=(615000, 655000), y_range=(470000, 510000)):
        """Scrape all grid squares incrementally. Returns the list of squares that could not be fetched
        (an empty list means success and the watermark has advanced)."""
        session = session or requests.Session()
        transformer = Transformer.from_crs("EPSG:2180", "EPSG:4326", always_xy=True)
        collection_date = pd.Timestamp.now()
        ts_end = int(time.time() * 1000)               # fixed BEFORE any request is made
        ts_start = int((self._get_watermark() - self._overlap).timestamp() * 1000)
        raw_filter = f"('Data modyfikacji'>={ts_start})AND('Data modyfikacji'<={ts_end})"

        st = self._step
        pending = [(x, y) for x in range(*x_range, st) for y in range(*y_range, st)]
        buffer, total = [], 0
        for rnd in range(retry_rounds + 1):
            failed = []
            for x, y in pending:
                bbox = f"{x},{y},{x + st},{y + st}"
                try:
                    feats = self._fetch_square(session, bbox, raw_filter)
                except Exception as e:
                    logging.error(f"Square failed: {e}")
                    failed.append((x, y)); continue
                buffer.extend(self._parse(feats, transformer, collection_date))
                total += len(feats)
                if len(buffer) >= 5000:
                    self._save_data(pd.DataFrame(buffer)); buffer = []
                time.sleep(self._sleep)
            pending = failed
            if not pending:
                break
            logging.warning(f"Round {rnd}: {len(pending)} squares failed, retrying")
            time.sleep(30)

        if buffer:
            self._save_data(pd.DataFrame(buffer))
        if pending:
            logging.error(f"{len(pending)} squares NOT collected. Watermark NOT advanced; run again.")
            return pending
        self._set_watermark(ts_end)
        logging.info(f"Done: {total} objects, watermark advanced.")
        return []


if __name__ == "__main__":
    scrapper = Scraper()
    failed = scrapper.fetch_warsaw_detailed()
    if failed:
        raise SystemExit(f"{len(failed)} squares were not collected; run again.")