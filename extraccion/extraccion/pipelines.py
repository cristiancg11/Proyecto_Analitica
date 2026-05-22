import csv
import os
import re
from urllib.parse import urlparse

import requests


class MultiCsvByDatasetPipeline:
    def __init__(self):
        self._files = {}
        self._writers = {}
        self._fieldnames = {}
        self._spider = None

    @classmethod
    def from_crawler(cls, crawler):
        pipeline = cls()
        pipeline._crawler = crawler
        return pipeline

    def open_spider(self, spider=None):
        if spider is None and hasattr(self, "_crawler"):
            spider = getattr(self._crawler, "spider", None)
        self._spider = spider
        self._files = {}
        self._writers = {}
        self._fieldnames = {}

    def close_spider(self, spider=None):
        for f in self._files.values():
            try:
                f.close()
            except Exception:
                pass

    def process_item(self, item, spider=None):
        if "_dataset_id" not in item:
            return item

        dataset_id = item.get("_dataset_id", "unknown")
        if dataset_id not in self._writers:
            file_name = f"{dataset_id}.csv"
            f = open(file_name, "w", newline="", encoding="utf-8")
            self._files[dataset_id] = f

            fieldnames = sorted(item.keys())
            self._fieldnames[dataset_id] = fieldnames
            writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
            self._writers[dataset_id] = writer
            writer.writeheader()

        writer = self._writers[dataset_id]
        writer.writerow(item)
        return item


class DownloadCsvPipeline:
    @staticmethod
    def _extract_resource_id(*values):
        for value in values:
            if not value:
                continue
            match = re.search(
                r"(?<![a-z0-9])([a-z0-9]{4}-[a-z0-9]{4})(?![a-z0-9])",
                str(value),
                flags=re.IGNORECASE,
            )
            if match:
                return match.group(1).lower()
        return None

    @staticmethod
    def _unique_path(path):
        if not os.path.exists(path):
            return path
        base, ext = os.path.splitext(path)
        counter = 1
        while True:
            candidate = f"{base}_{counter}{ext}"
            if not os.path.exists(candidate):
                return candidate
            counter += 1

    @classmethod
    def from_crawler(cls, crawler):
        pipeline = cls()
        pipeline._crawler = crawler
        pipeline._spider = None
        return pipeline

    def open_spider(self, spider=None):
        if spider is None and hasattr(self, "_crawler"):
            spider = getattr(self._crawler, "spider", None)
        self._spider = spider

    def process_item(self, item, spider=None):
        csv_url = item.get("csv_url")
        if not csv_url:
            return item

        if spider is None:
            spider = self._spider
        out_dir = getattr(spider, "out_dir", "data/raw") if spider else "data/raw"
        os.makedirs(out_dir, exist_ok=True)

        resource_id = item.get("resource_id") or self._extract_resource_id(
            csv_url, item.get("dataset_url")
        )
        filename = f"{resource_id}.csv" if resource_id else os.path.basename(urlparse(csv_url).path) or "dataset.csv"
        if not filename.lower().endswith(".csv"):
            filename = f"{filename}.csv"
        local_path = self._unique_path(os.path.join(out_dir, filename))

        with requests.get(csv_url, stream=True, timeout=120) as response:
            response.raise_for_status()
            with open(local_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)

        if resource_id:
            item["resource_id"] = resource_id
        item["local_path"] = local_path
        return item
