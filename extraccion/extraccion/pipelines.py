import csv


class MultiCsvByDatasetPipeline:
    def __init__(self):
        self._files = {}
        self._writers = {}
        self._fieldnames = {}

    def open_spider(self, spider):
        self._files = {}
        self._writers = {}
        self._fieldnames = {}

    def close_spider(self, spider):
        for f in self._files.values():
            try:
                f.close()
            except Exception:
                pass

    def process_item(self, item, spider):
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
