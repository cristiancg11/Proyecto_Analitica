# Define here the models for your scraped items
#
# See documentation in:
# https://docs.scrapy.org/en/latest/topics/items.html

import scrapy


class DatasetFileItem(scrapy.Item):
    dataset_title = scrapy.Field()
    dataset_url = scrapy.Field()
    resource_id = scrapy.Field()
    csv_url = scrapy.Field()
    local_path = scrapy.Field()


class ExtraccionItem(scrapy.Item):
    pass
