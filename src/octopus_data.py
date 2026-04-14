import time
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Literal
from urllib.parse import parse_qs, urlparse

import httpx

"""
https://agilebuddy.uk/tools/region-finder
https://developer.octopus.energy/guides/rest/api-endpoints/
MPAN ID,name,                           code,   multiplier, peak adder
10 	    Eastern England 	            A 	    2.1 	    13
11 	    East Midlands 	                B       2.0 	    14
12 	    London 	                        C 	    2.0 	    12
13 	    Merseyside and Northern Wales 	D 	    2.2     	13
14 	    West Midlands 	                E 	    2.1     	12
15 	    North Eastern England 	        F 	    2.1 	    12
16 	    North Western England 	        G 	    2.1     	12
20 	    Southern England 	            H 	    2.1 	    12
19 	    South Eastern England 	        J 	    2.2     	12
21 	    Southern Wales 	                K 	    2.2 	    12
22 	    South Western England 	        L 	    2.3     	11
23 	    Yorkshire 	                    M 	    2.2 	    13
18 	    Southern Scotland 	            N 	    2.1     	13
17 	    Northern Scotland 	            P       2.4     	12
"""

region_code = Literal[
    "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P"
]


class OctopusAPI:
    base_url = "https://api.octopus.energy/v1/"

    def accounts(self, account_number):
        with httpx.Client(base_url=self.base_url) as client:
            return client.get(f"/accounts/{account_number}")

    def products(
        self,
        brand: str | None = None,
        is_variable: bool | None = None,
        is_business: bool | None = False,
        available_at: datetime | None = None,
        is_green: bool | None = None,
        is_prepay: bool | None = None,
    ):
        params = {
            "brand": brand,
            "is_variable": is_variable,
            "is_business": is_business,
            "is_green": is_green,
            "available_at": available_at,
            "is_prepay": is_prepay,
        }
        with httpx.Client(
            base_url=self.base_url,
            params={key: value for key, value in params.items() if value is not None},
            follow_redirects=True,
        ) as client:
            response = client.get("/products/")
            match response.status_code:
                case HTTPStatus.OK:
                    return response.json()
                # TODO: handle everything else

    def prices(
        self,
        product,
        fuel: Literal["E", "G"] = "E",
        period_from: datetime | None = None,
        period_to: datetime | None = None,
        region: region_code = "C",
    ):
        params = {"period_from": period_from, "period_to": period_to}
        with httpx.Client(
            base_url=self.base_url,
            params={key: value for key, value in params.items() if value is not None},
        ) as client:
            response = client.get(
                f"/products/{product}/electricity-tariffs/{fuel}-1R-{product}-{region}/standard-unit-rates/"
            )
            match response.status_code:
                case HTTPStatus.OK:
                    body = response.json()
                    yield body
                    while url := body.get("next"):
                        time.sleep(0.1)
                        params = parse_qs(urlparse(url).query)
                        response = client.get(url, params=params)
                        try:
                            body = response.json()
                            yield body
                        except:
                            print(response)
                            return


if __name__ == "__main__":
    import polars as pl
    import tqdm

    api = OctopusAPI()
    data = []
    for body in tqdm.tqdm(
        api.prices(
            "AGILE-FLEX-22-11-25",
            period_from=datetime(2024, 1, 1, tzinfo=UTC),
            period_to=datetime(2025, 1, 1, tzinfo=UTC),
        )
    ):
        data.extend(body["results"])
        print(len(data), end="\r")

    df = pl.LazyFrame(data)
    df.sink_parquet("outputs/output.parquet")
    df.sink_csv("outputs/output.csv")
