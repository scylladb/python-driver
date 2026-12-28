# Copyright 2026 ScyllaDB, Inc.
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

import pytest

from cassandra import (ConsistencyLevel, OperationTimedOut, OperationType, RateLimitReached,
                       UnsupportedOperation, WriteType)
from cassandra.cluster import NoHostAvailable
from cassandra.connection import (ConnectionBusy, ConnectionException, ConnectionSendError,
                                  ConnectionShutdown)
from cassandra.error_category import ErrorCategory, error_category
from cassandra.pool import NoConnectionsAvailable
from cassandra.protocol import (ErrorMessage, InvalidRequestException, RateLimitReachedException,
                                ServerError, UnavailableErrorMessage, error_classes)

CONCLUSIVE = ErrorCategory.CONCLUSIVE
INTERMITTENT = ErrorCategory.INTERMITTENT
UNCERTAIN = ErrorCategory.UNCERTAIN

CL = ConsistencyLevel.QUORUM
COORDINATION = {'consistency': CL, 'required_responses': 2, 'received_responses': 0}
FAILURE = dict(COORDINATION, failures=1, error_code_map=None)

# The category of each error code, and the info that code's message carries.
ERROR_CODES = {
    0x0000: (UNCERTAIN, {}),  # SERVER_ERROR
    0x000A: (CONCLUSIVE, {}),  # PROTOCOL_ERROR
    0x0100: (UNCERTAIN, {}),  # AUTH_ERROR
    0x1000: (INTERMITTENT, {'consistency': CL, 'required_replicas': 2, 'alive_replicas': 0}),  # UNAVAILABLE
    0x1001: (INTERMITTENT, {}),  # OVERLOADED
    0x1002: (INTERMITTENT, {}),  # IS_BOOTSTRAPPING
    0x1003: (UNCERTAIN, {}),  # TRUNCATE_ERROR
    0x1100: (UNCERTAIN, dict(COORDINATION, write_type=WriteType.SIMPLE)),  # WRITE_TIMEOUT
    0x1200: (INTERMITTENT, dict(COORDINATION, data_retrieved=False)),  # READ_TIMEOUT
    0x1300: (INTERMITTENT, dict(FAILURE, data_retrieved=False)),  # READ_FAILURE
    0x1400: (CONCLUSIVE, {'keyspace': 'ks', 'function': 'f', 'arg_types': []}),  # FUNCTION_FAILURE
    0x1500: (UNCERTAIN, dict(FAILURE, write_type=WriteType.SIMPLE)),  # WRITE_FAILURE
    0x1600: (UNCERTAIN, {}),  # CDC_WRITE_FAILURE
    0x2000: (CONCLUSIVE, {}),  # SYNTAX_ERROR
    0x2100: (CONCLUSIVE, {}),  # UNAUTHORIZED
    0x2200: (CONCLUSIVE, {}),  # INVALID
    0x2300: (UNCERTAIN, {}),  # CONFIG_ERROR
    0x2400: (UNCERTAIN, {'keyspace': 'ks', 'table': 't'}),  # ALREADY_EXISTS
    0x2500: (INTERMITTENT, {}),  # UNPREPARED
    0x4321: (INTERMITTENT, {'op_type': OperationType.Write, 'rejected_by_coordinator': True}),  # RATE_LIMIT_ERROR from the coordinator
    0x8000: (UNCERTAIN, {}),  # client write error
}


def test_every_error_code_has_a_category():
    assert sorted(error_classes) == sorted(ERROR_CODES)


@pytest.mark.parametrize('code', sorted(error_classes), ids=hex)
def test_error_code(code):
    expected, info = ERROR_CODES[code]
    message = error_classes[code](code=code, message='an error', info=info)

    assert error_category(message) is expected
    assert error_category(message.to_exception()) is expected


def test_unknown_error_code():
    assert error_category(ErrorMessage(code=0x7777, message='an error', info=None)) is UNCERTAIN


@pytest.mark.parametrize('rejected_by_coordinator, expected', [(True, INTERMITTENT), (False, UNCERTAIN)])
def test_rate_limit(rejected_by_coordinator, expected):
    info = {'op_type': OperationType.Write, 'rejected_by_coordinator': rejected_by_coordinator}
    message = RateLimitReachedException(code=0x4321, message='an error', info=info)

    assert error_category(message) is expected
    assert error_category(message.to_exception()) is expected
    assert error_category(RateLimitReached(**info)) is expected


@pytest.mark.parametrize('error, expected', [
    (UnsupportedOperation('needs a newer protocol version'), CONCLUSIVE),
    (NoConnectionsAvailable('All request IDs are currently in use'), INTERMITTENT),
    (ConnectionBusy('Connection is overloaded'), INTERMITTENT),
    (ConnectionException('Host has been marked down or removed'), UNCERTAIN),
    (ConnectionShutdown('Connection is defunct'), UNCERTAIN),
    (ConnectionSendError('Failed to push request'), UNCERTAIN),
    (OperationTimedOut(), UNCERTAIN),
    (TypeError('Received an argument of invalid type'), UNCERTAIN),
    (ValueError('Too many arguments provided to bind()'), UNCERTAIN),
    (KeyboardInterrupt(), UNCERTAIN),
    (None, UNCERTAIN),
])
def test_driver_error(error, expected):
    assert error_category(error) is expected


def server_error():
    return ServerError(code=0x0000, message='an error', info={})


def invalid():
    return InvalidRequestException(code=0x2200, message='an error', info={}).to_exception()


def unavailable():
    return UnavailableErrorMessage(code=0x1000, message='an error', info=ERROR_CODES[0x1000][1]).to_exception()


@pytest.mark.parametrize('errors, expected', [
    ({}, INTERMITTENT),
    ({'h1': unavailable(), 'h2': NoConnectionsAvailable()}, INTERMITTENT),
    ({'h1': unavailable(), 'h2': invalid()}, CONCLUSIVE),
    ({'h1': invalid(), 'h2': server_error(), 'h3': unavailable()}, UNCERTAIN),
    ({'h1': NoHostAvailable('nested', {'h2': server_error()})}, UNCERTAIN),
    (['127.0.0.1'], UNCERTAIN),
    (None, UNCERTAIN),
])
def test_no_host_available(errors, expected):
    assert error_category(NoHostAvailable('Unable to complete the operation', errors)) is expected
