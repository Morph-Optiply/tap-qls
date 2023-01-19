"""Stream type classes for tap-qls."""

from pathlib import Path
from typing import Any, Optional

import requests
from singer_sdk import typing as th

from tap_qls.client import QlsStream

class ProductsStream(QlsStream):
    """Define custom stream."""

    name = "Products"
    path = "/fulfillment/products"
    primary_keys = ["id"]
    replication_key = "modified"
    records_jsonpath = "$.data[*]"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("company_id", th.StringType),
        th.Property("collection_id", th.StringType),
        th.Property("dimensions", th.CustomType({"type": ["object", "string"]})),
        th.Property("article_number", th.StringType),
        th.Property("ean", th.StringType),
        th.Property("name", th.StringType),
        th.Property("sku", th.StringType),
        th.Property("image_url", th.StringType),
        th.Property("country_code_of_origin", th.StringType),
        th.Property("hs_code", th.StringType),
        th.Property("need_barcode_picking", th.BooleanType),
        th.Property("need_best_before_stock", th.BooleanType),
        th.Property("need_serial_number", th.BooleanType),
        th.Property("amount_available", th.IntegerType),
        th.Property("amount_reserved", th.IntegerType),
        th.Property("amount_total", th.IntegerType),
        th.Property("price_cost", th.StringType),
        th.Property("price_store", th.StringType),
        th.Property("weight", th.IntegerType),
        th.Property("created", th.DateTimeType),
        th.Property("modified", th.DateTimeType),
        th.Property("foldable", th.BooleanType),
        th.Property(
            "suppliers",
            th.ArrayType(
                th.ObjectType(
                    th.Property("company_id", th.StringType),
                    th.Property("id", th.StringType),
                    th.Property("name", th.StringType),
                    th.Property(
                        "_joinData",
                        th.ObjectType(
                            th.Property("fulfillment_product_id", th.StringType),
                            th.Property("id", th.IntegerType),
                            th.Property("supplier_id", th.StringType),
                        ),
                    ),
                ),
            ),
        ),
        th.Property("barcodes", th.ArrayType(th.StringType)),
        th.Property("image_url_handheld", th.StringType),
        th.Property("barcodes_and_ean", th.ArrayType(th.StringType)),
    ).to_dict()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {
            "product_id": record["id"],
        }


class SellOrdersStream(QlsStream):
    """Define custom stream."""

    name = "Orders"
    path = "/fulfillment/orders"
    primary_keys = ["id"]
    replication_key = "modified"
    records_jsonpath = "$.data[*]"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("customer_reference", th.StringType),
        th.Property("amount_delivered", th.IntegerType),
        th.Property("amount_reserved", th.IntegerType),
        th.Property("amount_total", th.IntegerType),
        th.Property("status", th.StringType),
        th.Property("created", th.DateTimeType),
        th.Property("modified", th.DateTimeType),
        th.Property("cancelled", th.StringType),
        th.Property("hold", th.BooleanType),
        th.Property("processable", th.DateTimeType),
        th.Property("shop_integration_id", th.StringType),
        th.Property("shop_integration_reference", th.StringType),
        th.Property("need_customs_information", th.BooleanType),
        th.Property(
            "receiver_contact",
            th.ObjectType(
                th.Property("id", th.StringType),
                th.Property("companyname", th.StringType),
                th.Property("name", th.StringType),
                th.Property("street", th.StringType),
                th.Property("housenumber", th.StringType),
                th.Property("address2", th.StringType),
                th.Property("postalcode", th.StringType),
                th.Property("locality", th.StringType),
                th.Property("country", th.StringType),
                th.Property("email", th.StringType),
            ),
        ),
        th.Property(
            "delivery_options",
            th.ArrayType(th.CustomType({"type": ["object", "string"]})),
        ),
        th.Property(
            "brand",
            th.ObjectType(
                th.Property("id", th.StringType),
                th.Property("name", th.StringType),
            ),
        ),
        th.Property(
            "replenishment_order_products",
            th.ArrayType(th.CustomType({"type": ["object", "string"]})),
        ),
    ).to_dict()


class BuyOrdersStream(QlsStream):
    """Define custom stream."""

    name = "Buy orders"
    path = "/fulfillment/purchase-orders"
    primary_keys = ["id"]
    replication_key = "modified"
    records_jsonpath = "$.data[*]"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("customer_reference", th.StringType),
        th.Property("amount_expected", th.IntegerType),
        th.Property("amount_received", th.IntegerType),
        th.Property("preorder_allowed", th.BooleanType),
        th.Property("supplier_name", th.StringType),
        th.Property("status", th.StringType),
        th.Property("created", th.DateTimeType),
        th.Property("modified", th.DateTimeType),
        th.Property("cancelled", th.StringType),
        th.Property("expected", th.StringType),
    ).to_dict()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {
            "purchase_order_id": record["id"],
        }


class BuyOrdersByIdStream(QlsStream):
    """Define custom stream."""

    name = "Buy Orders By id"
    path = "/fulfillment/purchase-orders/{purchase_order_id}"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = BuyOrdersStream
    records_jsonpath = "$.data[*]"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("customer_reference", th.StringType),
        th.Property("customer_remarks", th.StringType),
        th.Property("amount_received", th.IntegerType),
        th.Property("amount_expected", th.IntegerType),
        th.Property("supplier_name", th.StringType),
        th.Property("preorder_allowed", th.BooleanType),
        th.Property("cancelled", th.StringType),
        th.Property("expected", th.StringType),
        th.Property("created", th.DateTimeType),
        th.Property("modified", th.DateTimeType),
        th.Property(
            "receipts",
            th.ArrayType(
                th.ObjectType(
                    th.Property("id", th.StringType),
                    th.Property("receiving_company_id", th.StringType),
                    th.Property("status", th.StringType),
                    th.Property("remarks", th.StringType),
                    th.Property("created", th.DateTimeType),
                    th.Property("modified", th.DateTimeType),
                    th.Property("received", th.StringType),
                    th.Property("closed", th.StringType),
                    th.Property(
                        "receipt_products",
                        th.ArrayType(th.CustomType({"type": ["object", "string"]})),
                    ),
                    th.Property(
                        "receipt_boxes",
                        th.ArrayType(th.CustomType({"type": ["object", "string"]})),
                    ),
                    th.Property(
                        "receipt_attachments",
                        th.ArrayType(th.CustomType({"type": ["object", "string"]})),
                    ),
                )
            ),
        ),
        th.Property(
            "products",
            th.ArrayType(
                th.ObjectType(
                    th.Property("id", th.StringType),
                    th.Property("product_id", th.StringType),
                    th.Property("amount_expected", th.IntegerType),
                    th.Property("amount_received", th.IntegerType),
                    th.Property("created", th.DateTimeType),
                    th.Property("modified", th.DateTimeType),
                    th.Property(
                        "product",
                        th.ObjectType(
                            th.Property("id", th.StringType),
                            th.Property("company_id", th.StringType),
                            th.Property("collection_id", th.StringType),
                            th.Property(
                                "dimensions",
                                th.CustomType({"type": ["object", "string"]}),
                            ),
                            th.Property("article_number", th.StringType),
                            th.Property("ean", th.StringType),
                            th.Property("name", th.StringType),
                            th.Property("sku", th.StringType),
                            th.Property("image_url", th.StringType),
                            th.Property("country_code_of_origin", th.StringType),
                            th.Property("hs_code", th.StringType),
                            th.Property("need_barcode_picking", th.BooleanType),
                            th.Property("need_best_before_stock", th.BooleanType),
                            th.Property("need_serial_number", th.BooleanType),
                            th.Property("amount_available", th.IntegerType),
                            th.Property("amount_reserved", th.IntegerType),
                            th.Property("amount_total", th.IntegerType),
                            th.Property("price_cost", th.StringType),
                            th.Property("price_store", th.StringType),
                            th.Property("weight", th.IntegerType),
                            th.Property("created", th.DateTimeType),
                            th.Property("modified", th.DateTimeType),
                            th.Property("foldable", th.BooleanType),
                            th.Property("barcodes", th.ArrayType(th.StringType)),
                            th.Property("bundle_products", th.ArrayType(th.StringType)),
                            th.Property("image_url_handheld", th.StringType),
                            th.Property(
                                "barcodes_and_ean",
                                th.ArrayType(th.StringType),
                            ),
                        ),
                    ),
                )
            ),
        ),
        th.Property(
            "events",
            th.ArrayType(
                th.ObjectType(
                    th.Property("id", th.StringType),
                    th.Property("receipt_id", th.StringType),
                    th.Property("message", th.StringType),
                    th.Property("created", th.DateTimeType),
                    th.Property("creator_name", th.StringType),
                )
            ),
        ),
    ).to_dict()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        ids = list(map(lambda receipt: receipt["id"], list(record["receipts"])))
        return {
            "purchase_order_id": record["id"],
            "receipt_ids": ids,
            "first_receipt_id": ids[0],
        }


class ReceiptLinesStream(QlsStream):
    """Define custom stream."""

    name = "Receipt Lines"
    receipt_ids = []
    id_pagination = "{first_receipt_id}" or None
    id_index = 0
    parent_stream_type = BuyOrdersByIdStream
    path = "/fulfillment/purchase-orders/{purchase_order_id}/receipts/" + id_pagination
    primary_keys = ["id"]
    records_jsonpath = "$.data[*]"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("purchase_order_id", th.StringType),
        th.Property("company_id", th.StringType),
        th.Property("status", th.StringType),
        th.Property("remarks", th.CustomType({"type": ["object", "string"]})),
        th.Property("created", th.DateTimeType),
        th.Property("modified", th.DateTimeType),
        th.Property("received", th.StringType),
        th.Property("closed", th.StringType),
        th.Property("receiving_company_id", th.StringType),
        th.Property(
            "receipt_attachments",
            th.ArrayType(th.CustomType({"type": ["object", "string"]})),
        ),
        th.Property(
            "receipt_boxes", th.ArrayType(th.CustomType({"type": ["object", "string"]}))
        ),
        th.Property(
            "receipt_products",
            th.ArrayType(th.CustomType({"type": ["object", "string"]})),
        ),
    ).to_dict()

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        receipt_ids = self.receipt_ids
        ids_len = len(receipt_ids)
        previous_token = previous_token or 0
        if ids_len > 0 and previous_token < ids_len - 1:
            next_page_token = previous_token + 1
            self.id_pagination = receipt_ids[next_page_token]
            return
        else:
            return None

    def prepare_request_payload(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Optional[dict]:
        self.receipt_ids = context["receipt_ids"]
        return


class ProductMasterCartonsStream(QlsStream):
    """Define custom stream."""

    name = "Product master cartons"
    path = "/fulfillment/products/{product_id}/master-cartons"
    primary_keys = ["id"]
    replication_key = None
    records_jsonpath = "$.data[*]"
    parent_stream_type = ProductsStream
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("product_id", th.StringType),
        th.Property("amount", th.IntegerType),
        th.Property("ean", th.StringType),
        th.Property("creator", th.StringType),
        th.Property("creator_company_id", th.StringType),
        th.Property("creator_user_id", th.StringType),
        th.Property("created", th.StringType),
        th.Property("modified", th.StringType),
        th.Property("deleted", th.StringType),
    ).to_dict()
