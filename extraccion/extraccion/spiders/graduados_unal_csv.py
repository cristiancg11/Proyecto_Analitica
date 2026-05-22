import scrapy

from extraccion.items import DatasetFileItem


class GraduadosUnalCsvSpider(scrapy.Spider):
    name = "graduados_unal_csv"
    allowed_domains = ["datos.gov.co", "www.datos.gov.co"]

    dataset_url = "https://www.datos.gov.co/Educaci-n/Estudiantes-Graduados-UNAL/3j5e-x7c4/about_data"
    resource_id = "3j5e-x7c4"

    def __init__(self, out_dir="data/raw", *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.out_dir = out_dir

    async def start(self):
        csv_url = f"https://www.datos.gov.co/api/views/{self.resource_id}/rows.csv?accessType=DOWNLOAD"
        yield DatasetFileItem(
            dataset_title="ESTUDIANTES GRADUADOS UNAL",
            dataset_url=self.dataset_url,
            resource_id=self.resource_id,
            csv_url=csv_url,
        )
