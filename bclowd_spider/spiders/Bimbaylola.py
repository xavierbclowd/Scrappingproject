from scrapy.utils.project import get_project_settings
import datetime, tldextract, json, scrapy
from bclowd_spider.items import ProductItem
from bclowd_spider.settings import upload_images_to_azure_blob_storage


class Bimbaylola(scrapy.Spider):
    name = "Bimbaylola"
    custom_settings = {
        # "DOWNLOADER_MIDDLEWARES": {
        #     'rotating_proxies.middlewares.RotatingProxyMiddleware': 610,
        #     'rotating_proxies.middlewares.BanDetectionMiddleware': 620,
        # },   
        
        "DOWNLOADER_MIDDLEWARES": {
            "scrapy_zyte_api.ScrapyZyteAPIDownloaderMiddleware": 633,
        },
        "DOWNLOAD_HANDLERS":{
            "http": "scrapy_zyte_api.ScrapyZyteAPIDownloadHandler",
            "https": "scrapy_zyte_api.ScrapyZyteAPIDownloadHandler",
        },
        "SPIDER_MIDDLEWARES" : {
            "scrapy_zyte_api.ScrapyZyteAPISpiderMiddleware": 100,
            "scrapy_zyte_api.ScrapyZyteAPIRefererSpiderMiddleware": 1000,
        },
        "ZYTE_API_TRANSPARENT_MODE":True,
        "DOWNLOAD_DELAY": 1,
        "DOWNLOAD_TIMEOUT": 15,
        "ZYTE_API_ENABLED": True,
        "ZYTE_API_KEY": "a5a11439555f4bde8f2b33c7ba8bb146",
        "ADDONS": {
            "scrapy_zyte_api.Addon": 500,
        },
        "CONCURRENT_REQUESTS":24,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 12
    }
    spec_mapping = [
        {"countryCode": "us", "urlCode": "us_en", "languageCode": "en"},
        {"countryCode": "es", "urlCode": "es_es", "languageCode": "es"},
    ]
    categories = [
        '/us_en/bags?start=0&sz=9999',
        '/us_en/ready-to-wear?start=0&sz=9999',
        '/us_en/shoes?start=0&sz=9999',
        '/us_en/accessories?start=0&sz=9999',
        '/us_en/small-leather-goods?start=0&sz=9999',
        '/us_en/jewelry?start=0&sz=9999',
        '/us_en/beachwear-summer?start=0&sz=9999',
    ]
    headers = {
        'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
        'accept-language': 'en-GB,en-US;q=0.9,en;q=0.8',
        'cache-control': 'no-cache',
        'pragma': 'no-cache',
        'sec-ch-ua': '"Google Chrome";v="123", "Not:A-Brand";v="8", "Chromium";v="123"',
        'sec-ch-ua-mobile': '?0',
        'sec-ch-ua-platform': '"Linux"',
        'sec-fetch-dest': 'document',
        'sec-fetch-mode': 'navigate',
        'sec-fetch-site': 'none',
        'sec-fetch-user': '?1',
        'upgrade-insecure-requests': '1',
        'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36',
    }

    base_url = "https://www.bimbaylola.com"

    def __init__(self, *args, **kwargs):
        super(Bimbaylola, self).__init__(*args, **kwargs)
        self.product_urls = {}  # {url: sku}
        self.category_scraping_done = False
        self.categories_finished = 0
        self.processed_products = []

    def extract_domain_domain_url(self, real_url):
        extracted = tldextract.extract(real_url)
        domain_without_tld = extracted.domain
        domain = domain_without_tld
        domain_url = extracted.registered_domain
        return domain, domain_url

    def start_requests(self):
        delivery_data = {}
        for item in self.spec_mapping:
            country_code = item.get('countryCode')
            url_code = item.get('urlCode')
            if country_code in ["mx", "cl", "sg"]:
                delivery_api = f"https://www.bimbaylola.{country_code}/{url_code}/content?id=deliveryAndReturns"
            else:
                delivery_api = f"https://www.bimbaylola.com/{url_code}/content?id=deliveryAndReturns"
            yield scrapy.Request(
                delivery_api,
                callback=self.get_delivery_data,
                headers=self.headers,
                dont_filter=True,
                cb_kwargs={'country_code': country_code, 'delivery_data': delivery_data, 'spec_cnt': len(self.spec_mapping)}
            )

    def get_delivery_data(self, response, country_code, delivery_data, spec_cnt):
        if response.status == 200:
            delivery_data[country_code] = json.loads(response.text)
        else:
            delivery_data[country_code] = None
        if len(delivery_data) >= spec_cnt:
            for cat_link in self.categories:
                cat_abs_url = self.base_url + cat_link
                yield scrapy.Request(
                    cat_abs_url,
                    callback=self.parse,
                    headers=self.headers,
                    dont_filter=True,
                    cb_kwargs={'delivery_data': delivery_data}
                )

    def parse(self, response, delivery_data):
        # Collect product URLs from category page
        product_elements = response.css('.base-product-grid__item')
        for product_element in product_elements:
            product_url = product_element.css('.base-product-tile-image a::attr(href)').get()
            sku = product_element.css('meta[itemprop="sku"]::attr(content)').get()
            if product_url:
                abs_url = self.base_url + product_url
                if abs_url not in self.product_urls:
                    self.product_urls[abs_url] = sku

        # Mark this category as finished
        self.categories_finished += 1
        self.logger.info(f"✓ Finished scraping category ({self.categories_finished}/{len(self.categories)})")

        # Check if ALL categories are done
        if self.categories_finished >= len(self.categories) and not self.category_scraping_done:
            yield scrapy.Request(
                self.base_url,
                callback=self.start_product_scraping,
                headers=self.headers,
                dont_filter=True,
                priority=1000,
                cb_kwargs={'delivery_data': delivery_data}
            )

    def start_product_scraping(self, response, delivery_data):
        """Called after all category pages are scraped"""
        if self.category_scraping_done:
            return

        self.category_scraping_done = True

        # Log the total count
        self.logger.info("=" * 80)
        self.logger.info(f"CATEGORY SCRAPING COMPLETE!")
        self.logger.info(f"TOTAL PRODUCTS FOUND: {len(self.product_urls)}")
        self.logger.info("=" * 80)
        self.logger.info("Starting parallel product scraping...")

        # Now yield requests for all products
        for product_url, sku in self.product_urls.items():
            yield scrapy.Request(
                product_url,
                callback=self.parse_product,
                headers=self.headers,
                dont_filter=True,
                cb_kwargs={'product_url': product_url, 'sku': sku, 'delivery_data': delivery_data}
            )

    def parse_product(self, response, product_url, sku, delivery_data):
        if response.status != 200 or sku in self.processed_products:
            return
        self.processed_products.append(sku)

        url_parts = product_url.split("/")
        url_without_language = "/".join(url_parts[2:])

        list_img = []
        sku_color = ''
        mpn = ''
        sku = ''
        brand = ''
        size_dimensions = []
        main_material = ''
        secondary_material = ''
        content = {}
        specification = {}

        script_tag_content = response.css('script[type="application/ld+json"]::text').get()
        if script_tag_content:
            json_data = json.loads(script_tag_content)
            mpn = json_data.get("mpn")
            brand = json_data["brand"]
            sku = json_data.get('sku')
            image = json_data.get("image")
            for img in image:
                list_img.append(img)
        all_script_tags = response.css('script').getall()
        for script_tag in all_script_tags:
            if "vuedata.Cart = {" in script_tag:
                script_tag_content = script_tag.strip().split("vuedata.TheProductDetails.product =")[1].split("};")[0] + "}"
                json_data = json.loads(script_tag_content)
                attributes = json_data.get("attributes")
                attribute = attributes[0]['attributes']
                composition_text = next((attr['value'][0] for attr in attribute if attr['label'] == 'Composition Text'), None)
                values = []
                if composition_text and "<br/>" in composition_text:
                    materials = composition_text.split("<br/>")
                    for data_material in materials:
                        label, value = data_material.split(": ")
                        values.append(value)
                    main_material = values[0]
                    secondary_material = values[1]
                else:
                    main_material = composition_text.split(":")[1]
                approximate_measurements_value = None
                for item in attributes:
                    for attribute in item.get("attributes", []):
                        if attribute["label"] == 'Special relevant info, used in PDP':
                            approximate_measurements_value = attribute["value"][0].split(": ")[1].strip()
                        elif attribute["label"] == 'Model info, used in PDP':
                            approximate_measurements = attribute["value"][0]
                            approximate_measurements_value = "".join(approximate_measurements.split(". ", 1)[1:])
                if approximate_measurements_value is not None:
                    size_dimensions.append(f'Measurement : {approximate_measurements_value}')
                else:
                    size_dimensions = []
                variationAttributes = json_data['variationAttributes']
                for variationAttribute in variationAttributes:
                    id = variationAttribute['id']
                    if 'color' in id:
                        sku_color = variationAttribute['values'][0].get("displayValue")
                break

        image_url = []
        is_production = get_project_settings().get("IS_PRODUCTION")
        if is_production:
            image_url = upload_images_to_azure_blob_storage(self, list_img)
        else:
            image_url = list_img

        time_stamp = datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        domain, domain_url = self.extract_domain_domain_url(response.url)

        country_code = self.spec_mapping[0]['countryCode']
        language_code = self.spec_mapping[0]['languageCode']

        content[language_code], specification[country_code] = self.get_content_and_specification(response, country_code, language_code, delivery_data)

        spec_cnt = len(self.spec_mapping)
        if spec_cnt == 1:
            item = ProductItem()
            item['date'] = time_stamp
            item['domain'] = domain
            item['domain_url'] = domain_url
            item['collection_name'] = ''
            item['brand'] = brand
            item['mpn'] = mpn
            item['product_badge'] = ''
            item['manufacturer'] = self.name
            item['sku'] = sku
            item['sku_color'] = sku_color
            item['main_material'] = main_material
            item['secondary_material'] = secondary_material
            item['image_url'] = image_url
            item['size_dimensions'] = size_dimensions
            item['content'] = content
            item['specification'] = specification
            yield item
            return

        for i, item in enumerate(self.spec_mapping):
            if i > 0:
                country_code = item.get('countryCode').lower()
                url_code = item.get('urlCode').lower()
                language_code = item.get('languageCode').lower()
                if country_code in ["mx", "cl", "sg"]:
                    country_url = f'https://www.bimbaylola.{country_code}/{url_code}/{url_without_language}'
                else:
                    country_url = f'{self.base_url}/{url_code}/{url_without_language}'
                yield scrapy.Request(
                    country_url,
                    callback=self.parse_another_country,
                    headers=self.headers,
                    dont_filter=True,
                    meta={'handle_httpstatus_list': [301, 302, 307, 403, 404, 410, 430, 500, 503]},
                    cb_kwargs={
                        'time_stamp': time_stamp,
                        'domain': domain,
                        'domain_url': domain_url,
                        'brand': brand,
                        'mpn': mpn,
                        'sku': sku,
                        'sku_color': sku_color,
                        'main_material': main_material,
                        'secondary_material': secondary_material,
                        'image_url': image_url,
                        'size_dimensions': size_dimensions,
                        'delivery_data': delivery_data,
                        'language_code': language_code,
                        'country_code': country_code,
                        'content': content,
                        'specification': specification,
                        'spec_cnt': spec_cnt
                    }
                )

    def parse_another_country(self, response, time_stamp, domain, domain_url, brand, mpn, sku, sku_color, main_material, secondary_material, image_url, size_dimensions, delivery_data, language_code, country_code, content, specification, spec_cnt):
        if response.status != 200 and len(content) != 0:
            item = ProductItem()
            item['date'] = time_stamp
            item['domain'] = domain
            item['domain_url'] = domain_url
            item['collection_name'] = ''
            item['brand'] = brand
            item['mpn'] = mpn
            item['product_badge'] = ''
            item['manufacturer'] = self.name
            item['sku'] = sku
            item['sku_color'] = sku_color
            item['main_material'] = main_material
            item['secondary_material'] = secondary_material
            item['image_url'] = image_url
            item['size_dimensions'] = size_dimensions
            item['content'] = content
            item['specification'] = specification
            yield item
            return

        content[language_code], specification[country_code] = self.get_content_and_specification(response, country_code, language_code, delivery_data)

        if len(content) >= spec_cnt:
            item = ProductItem()
            item['date'] = time_stamp
            item['domain'] = domain
            item['domain_url'] = domain_url
            item['collection_name'] = ''
            item['brand'] = brand
            item['mpn'] = mpn
            item['product_badge'] = ''
            item['manufacturer'] = self.name
            item['sku'] = sku
            item['sku_color'] = sku_color
            item['main_material'] = main_material
            item['secondary_material'] = secondary_material
            item['image_url'] = image_url
            item['size_dimensions'] = size_dimensions
            item['content'] = content
            item['specification'] = specification
            yield item

    def get_content_and_specification(self, response, country_code, language_code, delivery_data):
        sku_long_description = ''
        sku_short_description = ''
        sku_long_description_list = []
        sku_title = ''
        all_script_tags = response.css('script').getall()
        for script_tag in all_script_tags:
            if "vuedata.Cart = {" in script_tag:
                script_tag_content = script_tag.strip().split("vuedata.TheProductDetails.product =")[1].split("};")[0] + "}"
                json_data = json.loads(script_tag_content)
                sku_short_description = json_data.get("shortDescription")
                sku_description = json_data["attributes"][0]["attributes"]
                for item in sku_description:
                    sku_long = item["value"][0]
                    sku_long_description_list.append(sku_long)
                sku_title = json_data["productName"]
                sku_long_description = sku_short_description + ' '.join(sku_long_description_list)
                break

        currency = ''
        base_price = ''
        availability = ''
        sales_price = ''
        rating = ''
        sizes_list = []
        delivery_text = {}
        delivery_time = {}
        del_content = delivery_data[country_code]["content"]
        if del_content:
            rep_cont = del_content.split('<li><u>')[1].split('<li><u>')[0].replace('<li>', '').replace('</li>', '').replace('<ul>', '').replace('</ul>', '')
            spl_cont1 = rep_cont.split('</u>')[1]
            delivery_data = spl_cont1.split('.')
            keys_list = ['free', 'standard', 'express']

            for key, value in zip(keys_list, delivery_data):
                data = value.split('-')
                text = data[0][:-1]
                str_data = ''.join(text)
                times = value.split(str_data)[1]
                delivery_text[key] = str_data.strip()
                delivery_time[key] = times.strip()
        shipping_lead_time = '\n'.join(f"{key}: {value}" for key, value in delivery_time.items())
        shipping_expenses = '\n'.join(f"{key}: {value}" for key, value in delivery_text.items())

        all_script_tags = response.css('script').getall()
        for script_tag in all_script_tags:
            if "vuedata.Cart = {" in script_tag:
                script_tag_content = script_tag.strip().split("vuedata.TheProductDetails.product =")[1].split("};")[0] + "}"
                json_data = json.loads(script_tag_content)
                sales_value = json_data["price"]
                if sales_value:
                    sale_price = sales_value["sales"].get("decimalPrice")
                    sales_price = "{:.2f}".format(float(sale_price))
                base_value = json_data["price"]["list"]
                if base_value is not None:
                    price = base_value.get("value")
                    base_price = "{:.2f}".format(float(price))
                else:
                    base_price = sales_price
                availability = json_data['availability']["messages"][0]
                rating = json_data["rating"]
                currency = json_data["price"]["sales"].get("currency")
                variationAttributes = json_data['variationAttributes']
                for variationAttribute in variationAttributes:
                    id = variationAttribute['id']
                    if 'size' in id:
                        variantList = variationAttribute['values']
                        for size in variantList:
                            sizes = size['displayValue']
                            if sizes and sizes != 'UN':
                                sizes_list.append(sizes)

        product_availability = self.check_product_availability(availability)
        availability_status = product_availability[0]
        out_of_stock_text = product_availability[1]
        return (
            {
                "sku_title": sku_title,
                "short_description": sku_short_description,
                "sku_long_description": sku_long_description
            },
            {
                "lang": language_code,
                "domain_country_code": country_code,
                "currency": currency,
                "base_price": base_price if base_price else 0.0,
                "sales_price": sales_price if sales_price else 0.0,
                "active_price": sales_price if sales_price else 0.0,
                "stock_quantity": '',
                "availability": availability_status if availability_status else 'NA',
                "availability_message": out_of_stock_text if out_of_stock_text else 'NA',
                "shipping_lead_time": shipping_lead_time if shipping_lead_time else 'NA',
                "shipping_expenses": shipping_expenses if shipping_expenses else 0.0,
                "marketplace_retailer_name": 'bimbaylola',
                "condition": 'NEW',
                "reviews_rating_value": rating,
                "reviews_number": '',
                "size_available": sizes_list if sizes_list else [],
                "sku_link": response.url,
            }
        )

    def check_product_availability(self, availability):
        try:
            availability_value = availability.lower()
            if "in stock" in availability_value:
                out_of_stock_text = "AVAILABLE"
                return "Yes", out_of_stock_text
            else:
                out_of_stock_text = availability_value
                return "No", out_of_stock_text
        except Exception as e:
            print(f"get product availability error: {e}")
