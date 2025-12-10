from datetime import datetime
import json
import re
import scrapy
from scrapy.utils.project import get_project_settings
import tldextract
from bclowd_spider.items import ProductItem
from bclowd_spider.settings import upload_images_to_azure_blob_storage


class Tousone(scrapy.Spider):
    name = "Tous"

    custom_settings = {
        # "DOWNLOADER_MIDDLEWARES": {
        #     'rotating_proxies.middlewares.RotatingProxyMiddleware': 610,
        #     'rotating_proxies.middlewares.BanDetectionMiddleware': 620,
        #     'scrapy.downloadermiddlewares.httpproxy.HttpProxyMiddleware': 750,
        # },
        # "RETRY_ENABLED": True,
        "DOWNLOADER_MIDDLEWARES": {
            "scrapy_zyte_api.ScrapyZyteAPIDownloaderMiddleware": 633,
        },
        "DOWNLOAD_HANDLERS": {
            "http": "scrapy_zyte_api.ScrapyZyteAPIDownloadHandler",
            "https": "scrapy_zyte_api.ScrapyZyteAPIDownloadHandler",
        },
        "SPIDER_MIDDLEWARES": {
            "scrapy_zyte_api.ScrapyZyteAPISpiderMiddleware": 100,
            "scrapy_zyte_api.ScrapyZyteAPIRefererSpiderMiddleware": 1000,
        },
        "ZYTE_API_TRANSPARENT_MODE": True,
        "DOWNLOAD_DELAY": 1,
        "DOWNLOAD_TIMEOUT": 15,
        "ZYTE_API_ENABLED": True,
        "ZYTE_API_KEY": "a5a11439555f4bde8f2b33c7ba8bb146",
        "ADDONS": {
            "scrapy_zyte_api.Addon": 500,
        },
        "CONCURRENT_REQUESTS": 24,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 12,
    }

    spec_mapping = [
        {"countryCode": "es", "urlCode": "/es-es", "languageCode": "es"},
        {"countryCode": "us", "urlCode": "/us-en", "languageCode": "en"},
    ]

    category_list = [
        "/rest/v2/tousSite-es/products/search?query=::allCategories:1:&pageSize=525&currentPage=0&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:1:&pageSize=525&currentPage=1&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:1:&pageSize=525&currentPage=2&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:1:&pageSize=525&currentPage=3&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:1:&pageSize=525&currentPage=4&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:25:&pageSize=999&currentPage=0&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:35:&pageSize=999&currentPage=0&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        "/rest/v2/tousSite-es/products/search?query=::allCategories:18:&pageSize=999&currentPage=0&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
        # '/rest/v2/tousSite-es/products/search?query=::allCategories:4243:&pageSize=999&currentPage=0&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL',
        "/rest/v2/tousSite-es/products/search?query=::allCategories:1:&pageSize=525&currentPage=5&customerGroupId=anonymousCustomerGroup&sort=BASIC&fields=FULL",
    ]

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:98.0) Gecko/20100101 Firefox/98.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.5",
        "Accept-Encoding": "gzip, deflate",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Cache-Control": "max-age=0",
    }

    api_headers = {
        "Rest-API-id": "Maha4mmHxagCF4U4dcZK6MdywVvN2HNr9F7xbBH2s2ty97akdBafEKxwCmyfEQHn",
        "sec-ch-ua-platform": '"Windows"',
        # 'Referer': 'https://www.tous.com/es-es/kids-and-baby/c/4243',
        "sec-ch-ua": '"Not)A;Brand";v="8", "Chromium";v="138", "Google Chrome";v="138"',
        "sec-ch-ua-mobile": "?0",
        "traceparent": "00-2acab8147ef0e34edacfbc2a48a492c2-432a6774fd5f4ee8-01",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "X-TOUS-CHANNEL": "WEB",
    }

    base_url = "https://www.tous.com"

    def extract_domain_domain_url(self, real_url):
        extracted = tldextract.extract(real_url)
        domain_without_tld = extracted.domain
        domain = domain_without_tld
        domain_url = extracted.registered_domain
        return domain, domain_url

    def start_requests(self):
        for link in self.category_list:
            absolute_url = self.base_url + link
            yield scrapy.Request(
                absolute_url,
                callback=self.parse,
                headers=self.api_headers,
                dont_filter=True,
            )

    def parse(self, response):
        sku_id = ""
        json_data = json.loads(response.text)
        all_products = json_data["products"]
        for product in all_products:
            try:
                sku_id = product.get("code")
                product_link = product.get("url")
                absolute_url = (
                    self.base_url + self.spec_mapping[0]["urlCode"] + product_link
                )
                yield scrapy.Request(
                    absolute_url,
                    callback=self.parse_product,
                    headers=self.headers,
                    dont_filter=True,
                    cb_kwargs={"product_url": product_link, "sku_id": sku_id},
                )
            except json.JSONDecodeError as e:
                print(f"Failed to decode JSON: {e}")

    def handle_failure(self, failure):
        print(f"Request failed: {failure.request.url}")

    def parse_product(self, response, product_url, sku_id):
        if response.status == 404:
            print(f"Skipping 404 URL: {product_url}")
            return
        property_data = {}
        information_data = {}
        size_dimensions = []
        collection_name = ""
        color = ""
        brand = "TOUS"
        main_material = ""
        content = {}
        specification = {}
        script_tag_content = response.css(
            'script[type="application/ld+json"]::text'
        ).get()
        if script_tag_content:
            json_data = json.loads(script_tag_content)
            try:
                main_material = json_data.get("material")
                color = json_data.get("color")
            except Exception as e:
                pass
        properties = response.css(".variant-container")
        for prop in properties:
            variant_name = prop.css(".variant-name::text").get().strip()
            for property_container in prop.css(".property-container"):
                property_name = (
                    property_container.css(".property-name::text").get().strip()
                )
                property_value = (
                    property_container.css(".property-value::text").get().strip()
                )
                property_data[property_name] = property_value
                variant_properties = f"{variant_name} {property_name}: {property_value}"
                size_dimensions.append(variant_properties.strip())

        information = response.css(".list .property")
        for prop in information:
            information_name = prop.css(".property-name::text").get().strip()
            information_value = prop.css(".property-value::text").get().strip()
            information_data[information_name] = information_value
        collection = information_data.get("Collection")
        if collection:
            collection_name = collection.strip()
        list_img = []
        imgs = []
        img_list_1 = response.css("img.w-100::attr(src)").getall()
        img_list_2 = response.css(
            "div.position-relative>div.img.w-100>img::attr(data-src)"
        ).getall()
        imgs.extend(img_list_1)
        imgs.extend(img_list_2)
        for img in imgs:
            list_img.append(img)

        is_production = get_project_settings().get("IS_PRODUCTION")
        product_images_info = []
        if is_production:
            product_images_info = upload_images_to_azure_blob_storage(self, list_img)
        else:
            product_images_info = list_img
        time_stamp = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        domain, domain_url = self.extract_domain_domain_url(response.url)

        country_code = self.spec_mapping[0]["countryCode"]
        language_code = self.spec_mapping[0]["languageCode"]

        content[language_code], specification[country_code] = (
            self.get_content_and_specification(response, country_code, language_code)
        )
        if len(self.spec_mapping) == 1:
            item = ProductItem()
            item["date"] = time_stamp
            item["domain"] = domain
            item["domain_url"] = domain_url
            item["collection_name"] = collection_name
            item["brand"] = brand
            item["manufacturer"] = "Tous"
            item["sku"] = sku_id
            item["sku_color"] = color
            item["main_material"] = main_material
            item["image_url"] = product_images_info
            item["size_dimensions"] = size_dimensions
            item["content"] = content
            item["specification"] = specification
            yield item
            return

        for i, item in enumerate(self.spec_mapping):
            if i > 0:
                country_code = item.get("countryCode").lower()
                language_code = item.get("languageCode").lower()
                url_code = item.get("urlCode")
                url = f"{self.base_url}{url_code}{product_url}"
                yield scrapy.Request(
                    url,
                    callback=self.parse_another_country,
                    errback=self.handle_failure,
                    headers=self.headers,
                    dont_filter=True,
                    meta={
                        "handle_httpstatus_list": [
                            301,
                            302,
                            307,
                            403,
                            404,
                            410,
                            430,
                            500,
                            503,
                        ]
                    },
                    cb_kwargs={
                        "time_stamp": time_stamp,
                        "domain": domain,
                        "domain_url": domain_url,
                        "collection_name": collection_name,
                        "brand": brand,
                        "sku_id": sku_id,
                        "color": color,
                        "main_material": main_material,
                        "product_images_info": product_images_info,
                        "size_dimensions": size_dimensions,
                        "language_code": language_code,
                        "country_code": country_code,
                        "content": content,
                        "specification": specification,
                    },
                )

    def parse_another_country(
        self,
        response,
        time_stamp,
        domain,
        domain_url,
        collection_name,
        brand,
        sku_id,
        color,
        main_material,
        product_images_info,
        size_dimensions,
        language_code,
        country_code,
        content,
        specification,
    ):
        if response.status != 200 or "/p/" not in response.url:
            item = ProductItem()
            item["date"] = time_stamp
            item["domain"] = domain
            item["domain_url"] = domain_url
            item["collection_name"] = collection_name
            item["brand"] = brand
            item["manufacturer"] = "Tous"
            item["sku"] = sku_id
            item["sku_color"] = color
            item["main_material"] = main_material
            item["image_url"] = product_images_info
            item["size_dimensions"] = size_dimensions
            item["content"] = content
            item["specification"] = specification
            yield item
            return

        content[language_code], specification[country_code] = (
            self.get_content_and_specification(response, country_code, language_code)
        )

        if len(content) >= len(self.spec_mapping):
            item = ProductItem()
            item["date"] = time_stamp
            item["domain"] = domain
            item["domain_url"] = domain_url
            item["collection_name"] = collection_name
            item["brand"] = brand
            item["manufacturer"] = "Tous"
            item["sku"] = sku_id
            item["sku_color"] = color
            item["main_material"] = main_material
            item["image_url"] = product_images_info
            item["size_dimensions"] = size_dimensions
            item["content"] = content
            item["specification"] = specification
            yield item

    def get_content_and_specification(self, response, country_code, language_code):
        short_description = ""
        sku_title = ""
        long_description = ""
        script_tag_content = response.css(
            'script[type="application/ld+json"]::text'
        ).get()
        if script_tag_content:
            try:
                json_data = json.loads(script_tag_content)
                sku_title = json_data.get("name")
                short_description = json_data.get("description")
            except Exception as e:
                print("json load error: ", e)

        property_data = {}
        information_data = {}

        # Extract product properties
        properties = response.css(".variant-container .property-container")
        for prop in properties:
            name_tag = prop.css(".property-name::text").get()
            value_tag = prop.css(".property-value::text").get()
            if name_tag and value_tag:
                property_data[name_tag.strip()] = value_tag.strip()

        # Extract additional information
        information = response.css(".list.property")
        for prop in information:
            name_tag = prop.css(".property-name::text").get()
            value_tag = prop.css(".property-value::text").get()
            if name_tag and value_tag:
                information_data[name_tag.strip()] = value_tag.strip()

        # Combine description and property values
        sku_long_description = f"{short_description or ''}"
        for prop_name, prop_value in property_data.items():
            sku_long_description += f"{prop_name}: {prop_value} "
        for info_name, info_value in information_data.items():
            sku_long_description += f"{info_name}: {info_value} "

        if sku_long_description:
            long_description = sku_long_description.strip()

        currency_code = ""
        sale_price = ""
        base_price = ""
        shipping_expenses = ""
        shipping_lead_time = ""
        out_of_stock_text = ""
        availability_status = ""

        # Check if this is US or ES based on URL (handle redirect: us-en -> us-es)
        is_us_site = "/us-en/" in response.url or "/us-es/" in response.url
        is_es_site = "/es-es/" in response.url

        if is_us_site:
            # --- US: Extract BASE PRICE from JavaScript product object ---
            all_scripts = response.css("script::text").getall()
            for script_content in all_scripts:
                if "var product = {" in script_content:
                    # Extract BASE PRICE from: im_original_price: '365'
                    base_price_match = re.search(
                        r"im_original_price:\s*'([^']+)'", script_content
                    )
                    if base_price_match:
                        base_price = "{:.2f}".format(float(base_price_match.group(1)))
                    break
            # Default currency for US
            currency_code = "USD"

        elif is_es_site:
            # --- ES: Extract BASE PRICE from discounted price span ---
            # Try to get text from nested font tags
            discounted_price = response.css(
                "span.discounted-price.mr-2 font font::text"
            ).get()
            if not discounted_price:
                discounted_price = response.css(
                    "span.discounted-price.mr-2::text"
                ).get()

            if discounted_price:
                # Extract number from "129 €" - THIS IS BASE PRICE
                price_match = re.search(r"(\d+(?:[.,]\d+)?)", discounted_price.strip())
                if price_match:
                    base_price = "{:.2f}".format(
                        float(price_match.group(1).replace(",", "."))
                    )
            # If no discounted price found, base_price will be set to sale_price later

            # Default currency for ES
            currency_code = "EUR"

        # --- Extract SALES PRICE from JSON-LD for BOTH ES and US ---
        script_tags = response.css('script[type="application/ld+json"]::text').getall()
        for script_content in script_tags:
            try:
                json_data = json.loads(script_content)
                if "offers" in json_data:
                    price = json_data["offers"].get("price")
                    if price:
                        sale_price = "{:.2f}".format(float(price))
                        if not currency_code:  # If not set from site detection
                            currency_code = json_data["offers"].get("priceCurrency")
                        break
            except Exception:
                continue

        # --- ES: If no discounted price found, base_price = sale_price ---
        if is_es_site and not base_price and sale_price:
            base_price = sale_price

        # --- Extract shipping expense text ---
        shipping_expense = response.css(
            ".collapsable-content .collapse-title::text"
        ).get()
        if shipping_expense:
            shipping_expense = shipping_expense.strip()

        # --- Extract shipping lead time ---
        shipping_lead_time = response.css(
            "#product-images > div:nth-of-type(2) > div > div:nth-of-type(2) > div > div > div:nth-of-type(2) > div:nth-of-type(1) > h3::text"
        ).get()
        if shipping_lead_time:
            shipping_lead_time = shipping_lead_time.strip()

        # --- Check product availability based on site ---
        if is_us_site:
            # --- US: Extract availability from JSON-LD ---
            for script_content in script_tags:
                try:
                    json_data = json.loads(script_content)
                    if "offers" in json_data and "availability" in json_data["offers"]:
                        availability_schema = json_data["offers"]["availability"]
                        if "InStock" in availability_schema:
                            availability_status = "Yes"
                            out_of_stock_text = "AVAILABLE"
                        elif "OutOfStock" in availability_schema:
                            availability_status = "No"
                            out_of_stock_text = "OUT OF STOCK"
                        else:
                            availability_status = "No"
                            out_of_stock_text = availability_schema
                        break
                except Exception:
                    continue
        else:
            # --- ES: Check for "AÑADIR A LA BOLSA" text ---
            add_to_bag_div = response.css(
                "div.text-box:contains('AÑADIR A LA BOLSA')"
            ).get()
            if add_to_bag_div:
                availability_status = "Yes"
                out_of_stock_text = "AVAILABLE"
            else:
                availability_status = "No"
                out_of_stock_text = "OUT OF STOCK"

        # --- Extract sizes ---
        sizes = response.css(
            "#size-selector-desktop > div.sizes-list > button > span::text"
        ).getall()
        unique_sizes = list(set([s.strip() for s in sizes if s.strip()]))
        return (
            {
                "sku_title": (sku_title or "").strip(),
                "short_description": short_description,
                "sku_long_description": long_description,
            },
            {
                "lang": language_code,
                "domain_country_code": country_code,
                "currency": currency_code if currency_code else "default_currency_code",
                "base_price": base_price if base_price else 0.0,
                "sales_price": sale_price if sale_price else 0.0,
                "active_price": sale_price if sale_price else 0.0,
                "stock_quantity": "",
                "availability": availability_status if availability_status else "NA",
                "availability_message": (
                    out_of_stock_text if out_of_stock_text else "NA"
                ),
                "shipping_lead_time": (
                    shipping_lead_time if shipping_lead_time else "NA"
                ),
                "shipping_expenses": shipping_expenses if shipping_expenses else 0.0,
                "marketplace_retailer_name": "tous",
                "condition": "NEW",
                "reviews_rating_value": 0.0,
                "reviews_number": 0,
                "size_available": unique_sizes,
                "sku_link": response.url if response.url else "NA",
            },
        )

    def check_product_availability(self, product_available):
        try:
            availability_value = product_available
            if availability_value == True:
                out_of_stock_text = "AVAILABLE"
                return "Yes", out_of_stock_text
            else:
                out_of_stock_text = availability_value
                return "No", out_of_stock_text
        except Exception as e:
            return "No"
