# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import time
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from cassandra.cqlengine.query import BatchQuery
from cassandra.cqlengine.statements import BaseCQLStatement

# 2015-02-24 20:34:28.5 UTC
EXPECTED_MICROS = 1424810068500000


@contextmanager
def local_tz(tz):
    old = os.environ.get('TZ')
    os.environ['TZ'] = tz
    time.tzset()
    try:
        yield
    finally:
        if old is None:
            del os.environ['TZ']
        else:
            os.environ['TZ'] = old
        time.tzset()


def normalized(ts):
    return BaseCQLStatement('t', timestamp=ts).timestamp_normalized


@unittest.skipUnless(hasattr(time, 'tzset'), 'needs time.tzset')
class UsingTimestampTest(unittest.TestCase):
    # POSIX TZ string (no tzdata needed): local time is UTC+2.
    TZ = 'XST-2'

    def test_aware_datetime_uses_its_own_offset(self):
        utc = datetime(2015, 2, 24, 20, 34, 28, 500000, tzinfo=timezone.utc)
        plus2 = datetime(2015, 2, 24, 22, 34, 28, 500000, tzinfo=timezone(timedelta(hours=2)))
        minus5 = datetime(2015, 2, 24, 15, 34, 28, 500000, tzinfo=timezone(timedelta(hours=-5)))
        with local_tz(self.TZ):
            for ts in (utc, plus2, minus5):
                assert normalized(ts) == EXPECTED_MICROS, ts

    def test_aware_datetime_with_sub_second_offset(self):
        tz = timezone(timedelta(seconds=1, microseconds=600000))
        assert normalized(datetime(2015, 2, 24, 20, 34, 30, 100000, tzinfo=tz)) == EXPECTED_MICROS

    def test_naive_datetime_is_local_time(self):
        # Documented usage is timestamp(datetime.now()), so naive stays
        # local time.
        with local_tz(self.TZ):
            assert normalized(datetime(2015, 2, 24, 22, 34, 28, 500000)) == EXPECTED_MICROS

    def test_timedelta_is_relative_to_now(self):
        with local_tz(self.TZ):
            before = int(time.time() * 1e6)
            result = normalized(timedelta(seconds=10))
            after = int(time.time() * 1e6)
        assert before + 10000000 - 1000 <= result <= after + 10000000 + 1000

    def test_batch_aware_datetime_uses_its_own_offset(self):
        query = Mock()
        query.get_context.return_value = {}
        query.__str__ = Mock(return_value='INSERT ...')
        ts = datetime(2015, 2, 24, 20, 34, 28, 500000, tzinfo=timezone.utc)
        batch = BatchQuery(timestamp=ts)
        batch.queries.append(query)
        with local_tz(self.TZ), \
                patch('cassandra.cqlengine.query.conn.execute') as execute, \
                patch('cassandra.cqlengine.query.check_applied'):
            batch.execute()
        assert 'USING TIMESTAMP {0}'.format(EXPECTED_MICROS) in execute.call_args[0][0]
