import datetime as dt
import json
from urllib.parse import urlencode

import scrapy


class UnivalleSocrataSpider(scrapy.Spider):
    name = "univalle_socrata"
    allowed_domains = ["datos.gov.co"]
    custom_settings = {"ROBOTSTXT_OBEY": False}

    datasets = [
        {
            "dataset_id": "96ss-2484",
            "nombre": "graduados_univalle",
            "resource_url": "https://www.datos.gov.co/resource/96ss-2484.json",
        },
        {
            "dataset_id": "5f3a-r7ic",
            "nombre": "matriculados_univalle",
            "resource_url": "https://www.datos.gov.co/resource/5f3a-r7ic.json",
        },
        {
            "dataset_id": "5pqr-ifsd",
            "nombre": "matriculados_unal",
            "resource_url": "https://www.datos.gov.co/resource/5pqr-ifsd.json",
        },
        {
            "dataset_id": "3j5e-x7c4",
            "nombre": "graduados_unal",
            "resource_url": "https://www.datos.gov.co/resource/3j5e-x7c4.json",
        },
    ]

    limit = 50000

    def start_requests(self):
        for dataset in self.datasets:
            yield self._make_request(dataset=dataset, offset=0)

    def _make_request(self, dataset, offset):
        query = urlencode({"$limit": str(self.limit), "$offset": str(offset)})
        url = f"{dataset['resource_url']}?{query}"
        return scrapy.Request(
            url=url,
            callback=self.parse,
            errback=self.errback,
            cb_kwargs={"dataset": dataset, "offset": offset},
            headers={"Accept": "application/json"},
        )

    def parse(self, response, dataset, offset):
        try:
            rows = json.loads(response.text)
        except json.JSONDecodeError:
            self.logger.error("Respuesta no es JSON", extra={"url": response.url})
            return

        if not isinstance(rows, list):
            self.logger.error(
                "Respuesta JSON inesperada",
                extra={"url": response.url, "type": type(rows).__name__},
            )
            return

        fetched_at = dt.datetime.now(dt.timezone.utc).isoformat()
        for row in rows:
            if isinstance(row, dict):
                yield {
                    "_dataset_id": dataset["dataset_id"],
                    "_dataset_nombre": dataset["nombre"],
                    "_fetched_at": fetched_at,
                    **row,
                }

        if len(rows) == self.limit:
            yield self._make_request(dataset=dataset, offset=offset + self.limit)

    def errback(self, failure):
        request = failure.request
        self.logger.error(
            "Error solicitando dataset",
            extra={"url": request.url, "error": str(failure.value)},
        )
