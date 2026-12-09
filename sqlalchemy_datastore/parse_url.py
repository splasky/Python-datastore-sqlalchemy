# Copyright (c) 2017 The sqlalchemy-bigquery Authors
#
# Permission is hereby granted, free of charge, to any person obtaining a copy of
# this software and associated documentation files (the "Software"), to deal in
# the Software without restriction, including without limitation the rights to
# use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
# the Software, and to permit persons to whom the Software is furnished to do so,
# subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
# FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
# COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
# IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
# CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

from dataclasses import dataclass

from sqlalchemy.engine import URL


@dataclass(frozen=True)
class ConnectionOptions:
    project_id: str | None
    dataset_id: str | None
    database_id: str | None
    location: str | None
    credentials_path: str | None
    credentials_base64: str | None
    arraysize: int | None
    list_tables_page_size: int | None
    user_supplied_client: bool


def parse_url(url: URL) -> ConnectionOptions:
    query = dict(url.query)
    values = {
        name: query.pop(name, None)
        for name in ("database", "location", "credentials_path", "credentials_base64")
    }

    def read_integer(name: str) -> int | None:
        value = query.pop(name, None)
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            raise ValueError(f"Invalid integer for Datastore URL option {name}: {value}") from None

    arraysize = read_integer("arraysize")
    list_tables_page_size = read_integer("list_tables_page_size")
    user_supplied_client = query.pop("user_supplied_client", "false").lower() == "true"
    if query:
        names = ", ".join(sorted(query))
        raise ValueError(f"Unsupported Datastore URL options: {names}")

    return ConnectionOptions(
        project_id=url.host,
        dataset_id=url.database or None,
        database_id=values["database"],
        location=values["location"],
        credentials_path=values["credentials_path"],
        credentials_base64=values["credentials_base64"],
        arraysize=arraysize,
        list_tables_page_size=list_tables_page_size,
        user_supplied_client=user_supplied_client,
    )
