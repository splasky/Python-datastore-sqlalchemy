# Copyright (c) 2025 hychang <hychang.1997.tw@gmail.com>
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
"""Result-level coverage for equivalent SQL and GQL query forms."""

import pytest
from sqlalchemy import text


@pytest.mark.parametrize("predicate, expected", [
    ("(age > 20 AND country = 'Los Santos, San Andreas') OR country = 'Arland'", [16, 28]),
    ("(age > 20 AND country = 'Los Santos, San Andreas') OR country = 'Britannia'", [14, 28]),
    ("settings IS NULL AND age > 20", [28]),
    ("settings = NULL AND age > 20", [28]),
    ("settings IS NOT NULL", []),
])
def test_filtered_rows(conn, predicate, expected):
    result = conn.execute(text(f"SELECT age FROM users WHERE {predicate}"))
    assert sorted(result.scalars()) == expected


@pytest.mark.parametrize("query", [
    "SELECT COUNT(*) AS count_rows FROM (SELECT * FROM users WHERE age > 15) AS filtered",
    "AGGREGATE COUNT(*) OVER (SELECT * FROM users WHERE age > 15)",
])
def test_count_filtered_rows(conn, query):
    assert conn.execute(text(query)).scalar_one() == 2
