"""REST client handling, including QlsStream base class."""

from pathlib import Path
from typing import Any, Dict, Optional, Iterable

import requests
import copy
import time
from pendulum import parse
from singer_sdk.authenticators import BasicAuthenticator
from singer_sdk.streams import RESTStream
from singer_sdk.helpers.jsonpath import extract_jsonpath
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
import datetime

import singer
from singer import StateMessage

SCHEMAS_DIR = Path(__file__).parent / Path("./schemas")


class QlsStream(RESTStream):
    """Qls stream class."""
    extra_retry_statuses = [429,101]
    v2 = False
    modified_greater_than = "filter[modified <]"
    modified_less_than = "filter[modified >]"
    created_greater_than = "filter[created >]"
    created_less_than = "filter[created <]"
    timeout = 3600

    def url_base(self) -> str:
        company_id = self.config["company_id"]
        url = f"https://api.pakketdienstqls.nl/companies/{company_id}"
        if self.v2:
            url = f"https://api.pakketdienstqls.nl/v2/companies/{company_id}"
        return url

    today= None

    @property
    def authenticator(self) -> BasicAuthenticator:
        """Return a new authenticator object."""
        return BasicAuthenticator.create_for_stream(
            self,
            username=self.config.get("username"),
            password=self.config.get("password"),
        )

    @property
    def http_headers(self) -> dict:
        """Return the http headers needed."""
        headers = {}
        if "user_agent" in self.config:
            headers["User-Agent"] = self.config.get("user_agent")
        return headers

    def get_url(self, context: Optional[dict]) -> str:
        """Get stream entity URL.

        Developers override this method to perform dynamic URL generation.

        Args:
            context: Stream partition or context dictionary.

        Returns:
            A URL, optionally targeted to a specific partition or context.
        """
        url = "".join([self.url_base(), self.path or ""])
        vals = copy.copy(dict(self.config))
        vals.update(context or {})
        for k, v in vals.items():
            search_text = "".join(["{", k, "}"])
            if search_text in url:
                url = url.replace(search_text, self._url_encode(v))
        return url

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        if response.status_code not in [404, 204]:
            res_json = response.json()
            if len(res_json.get("pagination") or {}) == 0:
                next_page_token = None
            elif (res_json.get("pagination") or {}).get("nextPage"):
               next_page_token = int(res_json["pagination"]["page"]) + 1
            else:
                next_page_token = None
            return next_page_token

    def get_starting_time(self, context):
        start_date = self.config.get("start_date")
        if start_date:
            start_date = parse(self.config.get("start_date"))
        rep_key = self.get_starting_timestamp(context)
        return rep_key or start_date

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {}
        if next_page_token:
            params["page"] = next_page_token
        if self.replication_key:
            # get start date and rep minus
            start_date = self.get_starting_time(context) or datetime.datetime(2005, 1, 1) #fallback for date if not found in config or the state.
            replication_minus = start_date - datetime.timedelta(days=180)
            # format start date and rep minus
            start_date = start_date.strftime('%Y-%m-%dT%H:%M:%S.%f') if start_date else start_date
            replication_minus = replication_minus.strftime('%Y-%m-%dT%H:%M:%S.%f')

            # store today in a variable so we always use the same value
            if not self.today:
                tz = datetime.timezone(datetime.timedelta(hours=2), "GMT+2")
                today = datetime.datetime.now(tz)
                today = today.strftime('%Y-%m-%dT%H:%M:%S.%f')
                self.today = today
            
            # don't include date filtering for full syncs as response is not consistent
            if self.name in ["orders"]:
                params[self.modified_less_than] = start_date
                params[self.modified_greater_than] = self.today
                params[self.created_greater_than] = replication_minus
                params[self.created_less_than] = self.today
            else:
                if self.stream_state.get("replication_key_value"):
                    params[self.modified_less_than] = start_date
                    params[self.modified_greater_than] = self.today
                else:
                    params["sort"] = "id"
                    
        self.logger.info(f"Stream {self.name} Endpoint {self.path} Params {params}")
        return params

    def validate_response(self, response: requests.Response) -> None:
        try:
            response.json()
        except:
            self.logger.info(f"Invalid JSON response: {response.text}")
            self.logger.info(f"Failed on: {response.url}")
            self.logger.info(f"With params: {response.request.body}")
            raise RetriableAPIError(
                f"Non-JSON response (HTTP {response.status_code})", response
            )
        if (
            response.status_code in self.extra_retry_statuses
            or 500 <= response.status_code < 600
        ):
            msg = self.response_error_message(response)
            if response.status_code==429 and response.headers.get("retry-after"):
                time.sleep(abs(int(response.headers["retry-after"])))
            raise RetriableAPIError(msg, response)
        elif 400 <= response.status_code < 500 and response.status_code not in [404, 204]:
            msg = self.response_error_message(response)
            raise FatalAPIError(msg)

    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        if response.status_code not in [404, 204]:
            yield from extract_jsonpath(self.records_jsonpath, input=response.json())
    
    def get_records(self, context: Optional[dict]) -> Iterable[Dict[str, Any]]:
        """Get records with conditional sync logic."""
        sync_supplier_products = self.config.get("sync_supplier_products", True)

        if self.name == "supplier_products" and not sync_supplier_products:
            pass
        else:
            for record in self.request_records(context):
                yield record
    
    def _write_state_message(self) -> None:
        """Write out a STATE message with the latest state."""
        tap_state = self.tap_state

        if tap_state and tap_state.get("bookmarks"):
            for stream_name in tap_state.get("bookmarks").keys():
                if tap_state["bookmarks"][stream_name].get("partitions"):
                    tap_state["bookmarks"][stream_name] = {"partitions": []}

        singer.write_message(StateMessage(value=tap_state))


class QlsV2Stream(QlsStream):
    v2 = True

    modified_greater_than = "filter[less_than_modified]"
    modified_less_than = "filter[greater_than_modified]"

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        if response.status_code in [404, 204]:
            return None

        res_json = response.json()
        next_page_token = None
        if res_json.get("pagination") == []:
            return None

        if not (res_json.get("pagination") or {}).get('nextPage', False):
            return None

        if res_json.get("pagination"):
            if isinstance(res_json["pagination"].get("page"), str):
                next_page_token = int(res_json["pagination"]["page"]) + 1
            else:
                next_page_token = res_json["pagination"]["page"] + 1
        return next_page_token

    def validate_response(self, response):
        if response.status_code == 400:
            errors = response.json().get("errors", [])
            errors_list = ", ".join(errors) if isinstance(errors, list) else str(errors)
            if "Page number " in errors_list:
                self.logger.info("Page number out of range... Ignoring error")
                return None

        return super().validate_response(response)