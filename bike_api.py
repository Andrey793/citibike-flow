"""Small Citi Bike GBFS client shared by the UI and inference worker."""

from datetime import datetime, timezone
import json
import math
import os
import time
from urllib.error import URLError
from urllib.request import Request, urlopen


def read_feed(url):
    try:
        request = Request(url, headers={"User-Agent": "bike-availability-project/1.0"})
        with urlopen(request, timeout=8) as response:
            data = json.load(response)
        if not isinstance(data, dict) or not isinstance(data.get("data"), dict):
            raise ValueError("Invalid GBFS response")
        return data
    except (URLError, OSError, ValueError, TypeError) as error:
        raise ValueError("Citi Bike live data is unavailable. Please try again.") from error


def station_rows(feed):
    rows = feed["data"].get("stations")
    if not isinstance(rows,list) or not all(isinstance(row,dict) for row in rows):
        raise ValueError("Citi Bike returned an invalid station feed.")
    return rows


class BikeAPI:
    def __init__(self):
        self.discovery_url = os.getenv("GBFS_URL", "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json")
        self.feeds = None
        self.catalog = None
        self.statuses = {}
        self.status_expires = 0

    def feed_url(self, name):
        if self.feeds is None:
            discovery = read_feed(self.discovery_url)
            language = discovery["data"].get("en",{})
            feeds = language.get("feeds") if isinstance(language,dict) else None
            if not isinstance(feeds,list) or not all(isinstance(f,dict) and isinstance(f.get('name'),str) and isinstance(f.get('url'),str) for f in feeds):
                raise ValueError("Citi Bike returned an invalid feed directory.")
            self.feeds = {f["name"]: f["url"] for f in feeds}
            if not {"station_information","station_status"} <= self.feeds.keys():
                self.feeds = None
                raise ValueError("Citi Bike's feed directory is missing station data.")
        return self.feeds[name]

    def stations(self):
        """Fetch metadata once. short_name is the historical/model station ID."""
        if self.catalog is None:
            feed = read_feed(self.feed_url("station_information"))
            catalog = {}
            for station in station_rows(feed):
                original_id = station.get("short_name")
                api_id = station.get("station_id")
                if not isinstance(original_id, str) or not original_id.strip() or not isinstance(api_id, str) or not api_id:
                    continue
                lat, lon = station.get("lat"), station.get("lon")
                if not all(isinstance(v, (int, float)) and not isinstance(v,bool) and math.isfinite(v) for v in (lat, lon)):
                    continue
                if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                    continue
                if original_id in catalog:
                    raise ValueError(f"Ambiguous live station mapping: {original_id}")
                catalog[original_id] = {
                    "station_id": original_id, "api_station_id": api_id,
                    "name": station.get("name", original_id),
                    "latitude": lat, "longitude": lon, "capacity": station.get("capacity"),
                }
            if not catalog:
                raise ValueError("Citi Bike returned no usable stations.")
            self.catalog = catalog
        return self.catalog

    def availability(self, station_id):
        station = self.stations().get(station_id)
        if station is None:
            raise ValueError("This station is not present in the live station catalog.")
        if time.monotonic() >= self.status_expires:
            feed = read_feed(self.feed_url("station_status"))
            rows = station_rows(feed)
            if not all(isinstance(s.get("station_id"),str) for s in rows):
                raise ValueError("Live availability has invalid station identifiers.")
            statuses = {s["station_id"]: s for s in rows}
            # Honor the publisher's TTL; a cache hit still checks observation age.
            ttl = feed.get("ttl", 60)
            if not isinstance(ttl, (int, float)) or not math.isfinite(ttl) or ttl < 0:
                raise ValueError("Invalid live-feed cache lifetime.")
            self.statuses = statuses
            self.status_expires = time.monotonic() + min(ttl, 60)
        status = self.statuses.get(station["api_station_id"])
        if status is None:
            raise ValueError("Live availability is missing for this station.")
        if not all(status.get(flag) in (1, True) for flag in ("is_installed", "is_renting", "is_returning")):
            raise ValueError("This station is currently closed or unavailable for rentals/returns.")
        counts = [status.get(name) for name in ("num_bikes_available", "num_docks_available")]
        if not all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in counts):
            raise ValueError("Invalid live bike/dock counts.")
        reported = status.get("last_reported")
        if not isinstance(reported, (int, float)) or not math.isfinite(reported):
            raise ValueError("Live availability has no valid observation timestamp.")
        age = time.time() - reported
        if age < -60 or age > 300:
            raise ValueError("Live availability is stale. Please try again later.")
        current, docks = counts
        # Available docks exclude broken docks and docks occupied by disabled bikes.
        upper_bound = current + docks
        capacity = station.get("capacity")
        if isinstance(capacity, int) and capacity > 0:
            if current > capacity:
                raise ValueError("Live bike count exceeds the reported station capacity.")
            upper_bound = min(upper_bound, capacity)
        return {
            "current_available": current, "availability_limit": upper_bound,
            "availability_reported_at": datetime.fromtimestamp(reported, timezone.utc).isoformat(),
        }
