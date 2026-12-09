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
"""Datastore coverage for patterns from SQLAlchemy's dialect test suite."""

import pytest
from sqlalchemy import bindparam, column, select, table

users = table("users", column("age"))


@pytest.mark.parametrize(("ages", "expected"), [([14, 28], [14, 28]), ([], [])])
def test_expanding_bound_in(conn, ages, expected):
    statement = select(users.c.age).where(users.c.age.in_(bindparam("ages", expanding=True)))

    assert sorted(conn.execute(statement, {"ages": ages}).scalars()) == expected


def test_labels_and_ordered_pagination(conn):
    age_label = users.c.age.label("user_age")
    statement = select(age_label).order_by(users.c.age).limit(1).offset(1)

    row = conn.execute(statement).one()

    assert row._mapping[age_label] == 16
