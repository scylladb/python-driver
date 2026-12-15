# Copyright ScyllaDB, Inc.
#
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

import logging
import re

from cassandra.policies import RetryPolicy
from cassandra.protocol import ServerError


log = logging.getLogger(__name__)


class SchemaChangeRetryPolicy(RetryPolicy):
    """Recover test DDL rejected by a concurrent Scylla group 0 operation."""

    MAX_RETRIES = 4
    _DDL = re.compile(r'^\s*(?:CREATE|ALTER|DROP)\b', re.IGNORECASE)
    _CONFLICT_MESSAGES = (
        'Failed to apply group 0 change due to concurrent modification',
        'Failed to apply group0 change due to concurrent modification',
    )

    def on_request_error(self, query, consistency, error, retry_num):
        if (isinstance(error, ServerError)
                and error.message in self._CONFLICT_MESSAGES
                and self._DDL.match(getattr(query, 'query_string', ''))):
            # This specific rejection guarantees the group 0 command was not
            # applied. Retrying an unmarked DDL statement is therefore safe;
            # other server errors retain the driver's idempotency requirement.
            if retry_num >= self.MAX_RETRIES:
                return self.RETHROW, None
            log.warning('Retrying test DDL after a concurrent group 0 change '
                        '(retry %d/%d)', retry_num + 1, self.MAX_RETRIES)
            return self.RETRY, None, .1 * (retry_num + 1)
        return super().on_request_error(query, consistency, error, retry_num)
