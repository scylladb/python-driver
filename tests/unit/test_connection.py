# Copyright DataStax, Inc.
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
import itertools
import copy
import ssl
import unittest
import uuid
from io import BytesIO
import time
from threading import Event, Lock, get_ident
from unittest.mock import Mock, ANY, call, patch

from cassandra import AuthenticationFailed, ConsistencyLevel, OperationTimedOut
from cassandra.application_info import ApplicationInfoBase
from cassandra.cluster import Cluster
from cassandra.connection import (Connection, HEADER_DIRECTION_TO_CLIENT, ProtocolError,
                                  locally_supported_compressions, ConnectionHeartbeat, HeartbeatFuture, _Frame, Timer, TimerManager,
                                  ConnectionException, ConnectionSendError, ConnectionShutdown, ConnectionBusy, DefaultEndPoint, ShardAwarePortGenerator,
                                  DRIVER_NAME, DRIVER_VERSION, segment_codec_no_compression)
from cassandra.driver_config import DRIVER_CONFIG_OPTION, SESSION_ID_OPTION
from cassandra.ssl_session_cache import SSLSessionCache
from cassandra.marshal import uint8_pack, uint32_pack, int32_pack
from cassandra.protocol import (write_stringmultimap, write_int, write_string,
                                read_stringmap, AuthSuccessMessage, ReadyMessage,
                                SupportedMessage, ProtocolHandler, QueryMessage,
                                ResultMessage, RESULT_KIND_SET_KEYSPACE,
                                BadCredentials, OverloadedErrorMessage)

from tests.unit.utils import StubReporter, ThrowingReporter
from tests.util import wait_until, assertRegex
import pytest


class ConnectionTest(unittest.TestCase):

    def test_sender_released_stream_is_not_returned_again_by_reactor(self):
        connection = self.make_connection()
        stream = connection.get_request_id()
        callback = Mock()

        def decode_after_sender_cleanup(*args):
            with connection.lock:
                callback._stream_released_by_sender = True
                connection.request_ids.append(stream)
            return Mock(spec=ResultMessage)

        connection._requests[stream] = (callback, decode_after_sender_cleanup, [])
        header = _Frame(version=4, flags=0, stream=stream,
                        opcode=ResultMessage.opcode, body_offset=9, end_pos=9)
        connection.process_msg(header, b'')
        callback.assert_called_once()
        assert list(connection.request_ids).count(stream) == 1

    def test_missing_callback_does_not_return_already_released_stream(self):
        connection = self.make_connection()
        stream = connection.get_request_id()
        connection.request_ids.append(stream)
        connection._sender_released_request_ids.add(stream)
        header = _Frame(version=4, flags=0, stream=stream,
                        opcode=ResultMessage.opcode, body_offset=9, end_pos=9)
        connection.process_msg(header, b'')
        assert list(connection.request_ids).count(stream) == 1

    def test_late_orphan_response_does_not_scan_available_streams(self):
        from collections import deque

        class NoMembershipScan(deque):
            def __contains__(self, value):
                raise AssertionError('late response scanned free stream ids')

        connection = self.make_connection()
        stream = connection.get_request_id()
        connection.in_flight = 1
        connection.orphaned_request_ids.add(stream)
        connection.request_ids = NoMembershipScan(range(1, 20000))
        connection.highest_request_id = 19999
        connection.defunct = Mock()
        header = _Frame(version=4, flags=0, stream=stream,
                        opcode=ResultMessage.opcode, body_offset=9, end_pos=9)
        connection.process_msg(header, b'')
        connection.defunct.assert_not_called()
        assert connection.in_flight == 0
        assert connection.request_ids[-1] == stream

    def test_send_failure_preserves_a_new_owner_of_the_stream(self):
        connection = self.make_connection()
        replacement = (Mock(), Mock(), [])

        def push_after_reuse(data):
            connection._requests[7] = replacement
            raise OSError('wake-up failed after response and reuse')

        connection.push = push_after_reuse
        with pytest.raises(ConnectionSendError):
            connection.send_msg(Mock(), 7, Mock(), encoder=lambda *a, **k: b'frame')
        assert connection._requests[7] is replacement

    def test_keyspace_send_failure_and_response_have_one_owner(self):
        from collections import deque

        for response_first in (False, True):
            with self.subTest(response_first=response_first):
                connection = self.make_connection()
                connection.request_ids = deque([7])
                connection.defunct = Mock()
                completed = []
                captured = []

                def completed_keyspace(conn, error):
                    conn.in_flight -= 1
                    completed.append(error)

                def fail_after_extracting(message, stream, callback):
                    captured.append(callback)
                    if response_first:
                        callback(Mock(spec=ResultMessage))
                        connection.request_ids.append(stream)
                    raise ConnectionSendError('wake-up failed', connection.endpoint)

                connection.send_msg = fail_after_extracting
                if response_first:
                    connection.set_keyspace_async('ks', completed_keyspace)
                    assert completed == [None]
                else:
                    with pytest.raises(ConnectionSendError):
                        connection.set_keyspace_async('ks', completed_keyspace)
                    captured[0](Mock(spec=ResultMessage))
                    assert completed == []
                assert connection.in_flight == 0
                assert list(connection.request_ids) == [7]

    def test_defunct_exposes_error_with_defunct_state(self):
        connection = self.make_connection()
        error = ConnectionSendError('send failed', connection.endpoint)
        connection.close = Mock()
        connection.error_all_cp_sessions = Mock()
        connection.error_all_requests = Mock()

        def observe_defunct_state(*args, **kwargs):
            assert connection.is_defunct
            assert connection.last_error is error

        with patch('cassandra.connection.log.debug',
                   side_effect=observe_defunct_state):
            connection.defunct(error)

        assert connection.signaled_error

    def test_defunct_accepts_one_argument_in_subclass(self):
        class LegacyConnection(Connection):
            def defunct(self, exc):
                return super().defunct(exc)

        connection = LegacyConnection(DefaultEndPoint('1.2.3.4'))
        connection.close = Mock()
        error = ConnectionSendError('write failed', connection.endpoint)

        connection.defunct(error)

        assert connection.is_defunct
        assert connection.signaled_error

    def test_defunct_does_not_mark_remote_error_as_signaled(self):
        connection = self.make_connection()
        connection.close = Mock()

        connection.defunct(ConnectionException('read failed'))

        assert not connection.signaled_error

    def make_pending_requests(self, connection, count):
        # Register request callbacks as send_msg() does; record what each one
        # receives and on which thread.
        received = {}
        threads = set()
        all_received = Event()

        def make_callback(request_id):
            def callback(response):
                threads.add(get_ident())
                received[request_id] = response
                if len(received) == count:
                    all_received.set()
            return callback

        for request_id in range(count):
            connection._requests[request_id] = (make_callback(request_id), None, None)
        return received, threads, all_received

    def test_defunct_fails_requests_with_the_error_as_cause(self):
        # Pending requests still get a ConnectionShutdown with the same message,
        # and the I/O error that defuncted the connection is its cause, so it
        # can be told apart from an expected closure (#707).
        connection = self.make_connection()
        connection.close = Mock()
        received, _, _ = self.make_pending_requests(connection, 2)
        error = ConnectionResetError(104, 'Connection reset by peer')

        connection.defunct(error)

        assert len(received) == 2
        delivered = received[0]
        assert received[1] is delivered
        assert isinstance(delivered, ConnectionShutdown)
        assert str(delivered) == str(error)
        assert delivered.__cause__ is error

    def test_error_all_requests_delivers_connection_shutdown_as_is(self):
        # close() passes a ConnectionShutdown for an expected closure. It is not
        # wrapped again, so it has no cause.
        connection = self.make_connection()
        received, _, _ = self.make_pending_requests(connection, 2)
        shutdown = ConnectionShutdown('Connection to 1.2.3.4:9042 was closed')

        connection.error_all_requests(shutdown)

        assert len(received) == 2
        assert all(response is shutdown for response in received.values())
        assert shutdown.__cause__ is None

    def test_error_all_requests_from_thread_delivers_the_same_cause(self):
        # Past CALLBACK_ERR_THREAD_THRESHOLD the remaining callbacks run on a
        # separate thread; all of them must still see the original error.
        connection = self.make_connection()
        connection.close = Mock()
        count = Connection.CALLBACK_ERR_THREAD_THRESHOLD + 5
        received, threads, all_received = self.make_pending_requests(connection, count)
        error = BrokenPipeError(32, 'Broken pipe')

        connection.defunct(error)

        assert all_received.wait(5)
        assert len(threads) == 2
        delivered = received[0]
        assert all(response is delivered for response in received.values())
        assert isinstance(delivered, ConnectionShutdown)
        assert delivered.__cause__ is error

    def make_connection(self, **kwargs):
        c = Connection(DefaultEndPoint('1.2.3.4'), **kwargs)
        c._socket = Mock()
        c._socket.send.side_effect = lambda x: len(x)
        return c

    def make_header_prefix(self, message_class, version=Connection.protocol_version, stream_id=0):
        return bytes().join(map(uint8_pack, [
            0xff & (HEADER_DIRECTION_TO_CLIENT | version),
            0,  # flags (compression)
            0,  # MSB for v3+ stream
            stream_id,
            message_class.opcode  # opcode
        ]))

    def make_options_body(self):
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.1'],
            'COMPRESSION': []
        })
        return options_buf.getvalue()

    def make_error_body(self, code, msg):
        buf = BytesIO()
        write_int(buf, code)
        write_string(buf, msg)
        return buf.getvalue()

    def make_msg(self, header, body=""):
        return header + uint32_pack(len(body)) + body

    def test_connection_endpoint(self):
        endpoint = DefaultEndPoint('1.2.3.4')
        c = Connection(endpoint)
        assert c.endpoint == endpoint
        assert c.endpoint.address == endpoint.address

        c = Connection(host=endpoint)  # kwarg
        assert c.endpoint == endpoint
        assert c.endpoint.address == endpoint.address

        c = Connection('10.0.0.1')
        endpoint = DefaultEndPoint('10.0.0.1')
        assert c.endpoint == endpoint
        assert c.endpoint.address == endpoint.address

    def test_bad_protocol_version(self, *args):
        c = self.make_connection()
        c._requests = Mock()
        c.defunct = Mock()

        # read in a SupportedMessage response
        header = self.make_header_prefix(SupportedMessage, version=0x7f)
        options = self.make_options_body()
        message = self.make_msg(header, options)
        c._iobuf._io_buffer = BytesIO()
        c._iobuf.write(message)
        c.process_io_buffer()

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        assert isinstance(args[0], ProtocolError)

    def test_negative_body_length(self, *args):
        c = self.make_connection()
        c._requests = Mock()
        c.defunct = Mock()

        # read in a SupportedMessage response
        header = self.make_header_prefix(SupportedMessage)
        message = header + int32_pack(-13)
        c._iobuf._io_buffer = BytesIO()
        c._iobuf.write(message)
        c.process_io_buffer()

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        assert isinstance(args[0], ProtocolError)

    def test_v5_segment_header_split_across_reads(self):
        # a read that ends inside the next segment's 6-byte header must not lose those bytes
        def frame(stream):
            body = b'x' * 100
            return self.make_header_prefix(ReadyMessage, version=5, stream_id=stream) + int32_pack(len(body)) + body

        wire = BytesIO()
        segment_codec_no_compression.encode(wire, frame(1))
        segment_codec_no_compression.encode(wire, frame(2))
        data = wire.getvalue()
        first_segment_len = len(data) // 2

        for extra in range(8):
            with self.subTest(header_bytes_in_first_read=extra):
                c = self.make_connection()
                c.defunct = Mock()
                c._enable_checksumming()
                streams = []
                c.process_msg = lambda header, body: streams.append(header.stream)

                split_at = first_segment_len + extra
                for chunk in (data[:split_at], data[split_at:]):
                    c._iobuf.write(chunk)
                    c.process_io_buffer()

                c.defunct.assert_not_called()
                assert streams == [1, 2]

    def test_unsupported_cql_version(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        c.cql_version = "3.0.3"

        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['7.8.9'],
            'COMPRESSION': []
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        assert isinstance(args[0], ProtocolError)

    @patch('cassandra.connection._explicit_only_compressions', frozenset())
    def test_prefer_lz4_compression(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        c.cql_version = "3.0.3"

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # read in a SupportedMessage response
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy', 'lz4']
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        assert c.decompressor == locally_supported_compressions['lz4'][1]

    def _negotiate(self, compression, remote):
        c = self.make_connection(protocol_version=4)
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        c.cql_version = "3.0.3"
        c.compression = compression
        c._send_startup_message = Mock()
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {'CQL_VERSION': ['3.0.3'], 'COMPRESSION': remote})
        options = options_buf.getvalue()
        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)
        c.defunct.assert_not_called()
        return c

    @patch('cassandra.connection._explicit_only_compressions', frozenset(('lz4',)))
    @patch.dict('cassandra.connection.locally_supported_compressions',
                {'lz4': ('lz4compress', 'lz4decompress')}, clear=True)
    def test_auto_compression_skips_cython_only_lz4(self, *args):
        # Without the lz4 package, compression=True must not negotiate the built-in codec.
        c = self._negotiate(True, ['lz4'])
        assert c.decompressor is None
        assert c._send_startup_message.call_args[0][0] is None

    @patch('cassandra.connection._explicit_only_compressions', frozenset(('lz4',)))
    @patch.dict('cassandra.connection.locally_supported_compressions',
                {'lz4': ('lz4compress', 'lz4decompress'),
                 'snappy': ('snappycompress', 'snappydecompress')}, clear=True)
    def test_auto_compression_falls_back_past_cython_only_lz4(self, *args):
        assert self._negotiate(True, ['lz4', 'snappy']).decompressor == 'snappydecompress'

    @patch('cassandra.connection._explicit_only_compressions', frozenset(('lz4',)))
    @patch.dict('cassandra.connection.locally_supported_compressions',
                {'lz4': ('lz4compress', 'lz4decompress')}, clear=True)
    def test_requested_lz4_uses_cython_only_codec(self, *args):
        c = self._negotiate('lz4', ['lz4'])
        assert c.decompressor == 'lz4decompress'
        assert c._send_startup_message.call_args[0][0] == 'lz4'

    def test_requested_compression_not_available(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        # request lz4 compression
        c.compression = "lz4"

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # the server only supports snappy
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy']
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        assert isinstance(args[0], ProtocolError)

    def test_use_requested_compression(self, *args):
        c = self.make_connection(protocol_version=4)
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        # request snappy compression
        c.compression = "snappy"

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # the server only supports snappy
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy', 'lz4']
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        assert c.decompressor == locally_supported_compressions['snappy'][1]

    def test_disable_compression(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message)}
        c.defunct = Mock()
        # disable compression
        c.compression = False

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # read in a SupportedMessage response
        header = self.make_header_prefix(SupportedMessage)

        # the server only supports snappy
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy', 'lz4']
        })
        options = options_buf.getvalue()

        message = self.make_msg(header, options)
        c.process_msg(message, len(message) - 8)

        assert c.decompressor == None

    def test_startup_message_can_be_sent_without_extra_options(self):
        """
        _send_startup_message defaults extra_options to None but splats it, so
        omitting it raised a TypeError that defunct_on_error turned into a silent
        defunct: no STARTUP frame was ever sent.

        The only caller inside the driver always passes a dict, so the default
        went unexercised; the caller that does omit it is the mock the simulacron
        heartbeat test installs over the options exchange, which has therefore
        been defuncting every connection it touched.
        """
        c = self.make_connection()
        c.send_msg = Mock()
        c.defunct = Mock()
        c.cql_version = '3.0.3'

        c._send_startup_message(no_compact=True)

        c.defunct.assert_not_called()
        c.send_msg.assert_called_once()
        options = c.send_msg.call_args[0][0].options
        assert options['DRIVER_NAME'] == DRIVER_NAME
        assert options['NO_COMPACT'] == 'true'

    def test_not_implemented(self):
        """
        Ensure the following methods throw NIE's. If not, come back and test them.
        """
        c = self.make_connection()
        with pytest.raises(NotImplementedError):
            c.close()

    def test_set_keyspace_blocking(self):
        c = self.make_connection()

        assert c.keyspace == None
        c.set_keyspace_blocking(None)
        assert c.keyspace == None

        c.keyspace = 'ks'
        c.set_keyspace_blocking('ks')
        assert c.keyspace == 'ks'

    def test_set_keyspace_blocking_escapes_quotes(self):
        """
        Test that set_keyspace_blocking properly escapes double quotes in
        keyspace names to prevent CQL injection. This is the Python equivalent
        of the vulnerability fixed in the Go driver:
        https://github.com/scylladb/gocql/pull/783
        """
        c = self.make_connection()
        c.wait_for_response = Mock(return_value=ResultMessage(kind=RESULT_KIND_SET_KEYSPACE))

        c.set_keyspace_blocking('my"ks')
        query_msg = c.wait_for_response.call_args[0][0]
        assert query_msg.query == 'USE "my""ks"', (
            "Double quotes in keyspace name must be escaped as double-double quotes")

    def test_set_keyspace_async_escapes_quotes(self):
        """
        Test that set_keyspace_async properly escapes double quotes in
        keyspace names to prevent CQL injection.
        """
        c = self.make_connection()
        c.lock = Lock()
        c.in_flight = 0
        c.max_request_id = 100
        c.get_request_id = Mock(return_value=1)
        c.send_msg = Mock()

        callback = Mock()
        c.set_keyspace_async('my"ks', callback)

        query_msg = c.send_msg.call_args[0][0]
        assert query_msg.query == 'USE "my""ks"', (
            "Double quotes in keyspace name must be escaped as double-double quotes")

    def test_set_keyspace_async_failed_send_returns_reserved_stream(self):
        for failure, should_defunct in ((ConnectionBusy('busy'), False),
                                        (RuntimeError('unknown write'), True)):
            with self.subTest(failure=failure):
                c = self.make_connection()
                c.in_flight = 0
                c.get_request_id = Mock(return_value=7)
                c.send_msg = Mock(side_effect=failure)
                c.defunct = Mock()

                with pytest.raises(type(failure)):
                    c.set_keyspace_async('ks', Mock())

                assert c.in_flight == 0
                returned_request_id = c.request_ids.pop()
                assert returned_request_id == 7
                if should_defunct:
                    c.defunct.assert_called_once()
                else:
                    c.defunct.assert_not_called()

    def test_send_msg_passes_negotiated_features_to_encoder(self):
        """
        send_msg must hand the connection's negotiated ProtocolFeatures to the
        encoder, so message serialization can emit fields belonging to protocol
        extensions exactly on the connections that negotiated them.
        """
        c = self.make_connection()
        c.push = Mock()
        captured = {}

        def encoder(msg, stream_id, protocol_version, compressor, allow_beta_protocol_version,
                    protocol_features=None):
            captured['protocol_features'] = protocol_features
            return b'encoded-frame'

        c.send_msg(Mock(), 1, cb=Mock(), encoder=encoder, decoder=Mock())

        assert captured['protocol_features'] is c.features
        c.push.assert_called_once_with(b'encoded-frame')

    def test_set_connection_class(self):
        cluster = Cluster(connection_class='test')
        assert 'test' == cluster.connection_class

    def test_connection_shutdown_includes_last_error(self):
        """
        Test that ConnectionShutdown exceptions include the last_error when available.
        This helps debug issues like "Bad file descriptor" by showing the original cause.
        See https://github.com/scylladb/python-driver/issues/614
        """
        c = self.make_connection()
        c.lock = Lock()
        c._requests = {}

        # Simulate the connection becoming defunct with a specific error
        original_error = OSError(9, "Bad file descriptor")
        c.is_defunct = True
        c.last_error = original_error

        # send_msg should raise ConnectionShutdown that includes the last_error
        with pytest.raises(ConnectionShutdown) as exc_info:
            c.send_msg(Mock(), 1, Mock())

        # Verify the error message includes the original error
        error_message = str(exc_info.value)
        assert "is defunct" in error_message
        assert "Bad file descriptor" in error_message

    def test_connection_shutdown_closed_includes_last_error(self):
        """
        Test that ConnectionShutdown exceptions for closed connections include last_error.
        """
        c = self.make_connection()
        c.lock = Lock()
        c._requests = {}

        # Simulate the connection being closed with a specific error
        original_error = OSError(9, "Bad file descriptor")
        c.is_closed = True
        c.last_error = original_error

        # send_msg should raise ConnectionShutdown that includes the last_error
        with pytest.raises(ConnectionShutdown) as exc_info:
            c.send_msg(Mock(), 1, Mock())

        # Verify the error message includes the original error
        error_message = str(exc_info.value)
        assert "is closed" in error_message
        assert "Bad file descriptor" in error_message

    def test_wait_for_responses_shutdown_includes_last_error(self):
        """
        Test that wait_for_responses raises ConnectionShutdown with last_error.
        """
        c = self.make_connection()
        c.lock = Lock()
        c._requests = {}

        # Simulate the connection being defunct with a specific error
        original_error = OSError(9, "Bad file descriptor")
        c.is_defunct = True
        c.last_error = original_error

        # wait_for_responses should raise ConnectionShutdown that includes the last_error
        with pytest.raises(ConnectionShutdown) as exc_info:
            c.wait_for_responses(Mock())

        # Verify the error message includes the original error
        error_message = str(exc_info.value)
        assert "already closed" in error_message
        assert "Bad file descriptor" in error_message

    def test_wait_for_responses_releases_request_id_when_send_fails(self):
        c = self.make_connection()
        c._socket_writable = False
        initial_in_flight = c.in_flight
        initial_request_ids = len(c.request_ids)

        with pytest.raises(ConnectionBusy):
            c.wait_for_responses(Mock())

        assert c.in_flight == initial_in_flight
        assert len(c.request_ids) == initial_request_ids
        assert not c._requests

    def test_wait_for_responses_releases_request_id_when_send_raises_after_registration(self):
        c = self.make_connection()
        c.close = Mock()
        c.push = Mock(side_effect=ConnectionException("write failed"))
        initial_in_flight = c.in_flight
        initial_request_ids = len(c.request_ids)

        with pytest.raises(ConnectionSendError):
            c.wait_for_responses(QueryMessage("SELECT * FROM system.local", ConsistencyLevel.ONE))

        assert c.is_defunct
        c.close.assert_called_once_with()
        assert c.in_flight == initial_in_flight
        assert len(c.request_ids) == initial_request_ids
        assert not c._requests

    def test_wait_for_responses_retires_connection_after_later_push_fails(self):
        c = self.make_connection()
        c.close = Mock()
        c.push = Mock(side_effect=[None, ConnectionException("write failed")])
        messages = [QueryMessage("SELECT * FROM system.local", ConsistencyLevel.ONE) for _ in range(3)]
        initial_request_ids = len(c.request_ids)

        with pytest.raises(ConnectionSendError):
            c.wait_for_responses(*messages)

        assert c.push.call_count == 2
        assert c.is_defunct
        c.close.assert_called_once_with()
        assert c.in_flight == 0
        assert len(c.request_ids) == initial_request_ids - 1
        assert not c._requests
        with pytest.raises(ConnectionShutdown):
            c.wait_for_responses(messages[0])


class DerivedConnectionLimitsTest(unittest.TestCase):
    """
    max_request_id and orphaned_threshold are derived from max_in_flight, which
    is tuned at runtime -- assigned on the class, or patched in a test -- so a
    value derived once would not follow it.
    """

    def test_the_derivations(self):
        assert Connection.max_request_id_for(32768) == 32767
        assert Connection.max_request_id_for(256) == 255
        # Capped at the stream id range the protocol can address.
        assert Connection.max_request_id_for(2 ** 20) == (2 ** 15) - 1
        assert Connection.orphaned_threshold_for(32768) == 24576
        assert Connection.orphaned_threshold_for(256) == 192
        # Capped the same way, and for the same reason.
        assert Connection.orphaned_threshold_for(2 ** 20) == 24576

    def test_the_threshold_stays_within_the_ids_a_connection_holds(self):
        """
        A connection hands out request ids zero through max_request_id, so it
        can hold no more orphans than one more than that. A threshold above the
        pool is one `len(orphaned_request_ids) >= orphaned_threshold` never
        reaches, which leaves orphan-based connection replacement dead -- what a
        max_in_flight raised past the stream id range used to do.
        """
        for max_in_flight in (2, 256, 32768, 2 ** 16, 2 ** 20):
            pool = Connection.max_request_id_for(max_in_flight) + 1

            assert Connection.orphaned_threshold_for(max_in_flight) <= pool, max_in_flight

    def test_a_connection_derives_both_from_the_limit_in_force(self):
        """
        The regression this guards: __init__ derives them, so a limit tuned
        before the connection is built is the one it carries. Deriving them once
        on the class instead left every connection at the original bound.
        """
        with patch('cassandra.connection.Connection.max_in_flight', 50):
            connection = Connection(DefaultEndPoint('1.2.3.4'))

        assert connection.max_request_id == 49
        assert connection.orphaned_threshold == 37

    def test_the_limits_follow_a_runtime_assignment(self):
        """
        Connection.max_in_flight = N on the class, which the integration tests
        covering the in-flight bound do. A limit derived once would leave the
        pool's `in_flight < max_request_id` gate at the old value and never
        trip.
        """
        original = Connection.max_in_flight
        try:
            Connection.max_in_flight = 50

            assert Connection.max_request_id_for(Connection.max_in_flight) == 49
            assert Connection.orphaned_threshold_for(Connection.max_in_flight) == 37
        finally:
            Connection.max_in_flight = original

    def test_the_limits_follow_a_patched_limit(self):
        """
        The other shape the integration tests use.
        """
        with patch('cassandra.connection.Connection.max_in_flight', 2):
            assert Connection.max_request_id_for(Connection.max_in_flight) == 1
            assert Connection.orphaned_threshold_for(Connection.max_in_flight) == 1

    def test_a_subclass_that_lowers_the_limit_derives_its_own(self):
        class Small(Connection):
            max_in_flight = 256

        assert Small.max_request_id_for(Small.max_in_flight) == 255
        assert Small.orphaned_threshold_for(Small.max_in_flight) == 192
        # The point of deriving: a connection can hold no more orphans than it
        # has request ids, so the base class's 24576 could never be reached.
        assert Small.orphaned_threshold_for(Small.max_in_flight) < Small.max_in_flight


class StartupOptionsTest(unittest.TestCase):
    """
    Covers the options the driver puts in the STARTUP frame, by driving a
    connection through the SUPPORTED response that triggers it and reading the
    frame it hands to send_msg.
    """

    SESSION_ID = uuid.UUID('91b0b1a2-0000-4000-8000-000000000001')

    def startup_options(self, **kwargs):
        c = Connection(DefaultEndPoint('1.2.3.4'), **kwargs)
        c._socket = Mock()
        c.send_msg = Mock()
        c.defunct = Mock()

        c._handle_options_response(
            SupportedMessage(cql_versions=['3.0.3'], options={'COMPRESSION': []}))

        c.defunct.assert_not_called()
        c.send_msg.assert_called_once()
        return c.send_msg.call_args[0][0].options

    def test_session_id_is_reported(self):
        options = self.startup_options(session_id=self.SESSION_ID)

        assert options[SESSION_ID_OPTION] == str(self.SESSION_ID)

    def test_session_id_is_absent_when_not_configured(self):
        """
        Connections built outside of a Cluster (lower-level integrations, tests)
        have no cluster to be correlated with, so they report no SESSION_ID
        rather than an empty one.
        """
        options = self.startup_options()

        assert SESSION_ID_OPTION not in options

    def test_application_info_cannot_override_the_session_id(self):
        """
        SESSION_ID is driver-owned: it is what correlates a cluster's connections
        in the clients table, so an application-supplied value must not win.
        """
        class SpoofingApplicationInfo(ApplicationInfoBase):
            def add_startup_options(self, options):
                options[SESSION_ID_OPTION] = 'not-the-session-id'
                options['APPLICATION_NAME'] = 'app'

        options = self.startup_options(session_id=self.SESSION_ID,
                                       application_info=SpoofingApplicationInfo())

        assert options[SESSION_ID_OPTION] == str(self.SESSION_ID)
        # Keys the driver does not own must still come through.
        assert options['APPLICATION_NAME'] == 'app'

    def test_application_info_cannot_override_the_driver_config(self):
        """
        DRIVER_CONFIG is driver-owned too: an operator reading it out of the
        clients table must be reading the driver's description of itself, not an
        application's. That has to hold on the connections and in the
        configurations that report none of their own, which is where merely
        writing it last would leave the application's value standing.
        """
        class SpoofingApplicationInfo(ApplicationInfoBase):
            def add_startup_options(self, options):
                options[DRIVER_CONFIG_OPTION] = '{"version":999,"spoofed":true}'
                options['APPLICATION_NAME'] = 'app'

        # Four independent guarantees, each in its own subtest: run sequentially
        # the first regression would hide the other three, and which of them
        # break is what says where the hole is.
        ABSENT = object()
        cases = [
            ("a pool connection reports no configuration at all",
             {'driver_config_reporter': StubReporter()},
             ABSENT),
            ("nor does a control connection with reporting disabled",
             {'is_control_connection': True},
             ABSENT),
            ("a dropped report is not a hole for one either",
             {'is_control_connection': True, 'driver_config_reporter': ThrowingReporter()},
             ABSENT),
            ("the driver's own report wins where there is one",
             {'is_control_connection': True, 'driver_config_reporter': StubReporter()},
             StubReporter.REPORT),
        ]

        for description, kwargs, expected in cases:
            with self.subTest(description):
                options = self.startup_options(session_id=self.SESSION_ID,
                                               application_info=SpoofingApplicationInfo(),
                                               **kwargs)
                if expected is ABSENT:
                    assert DRIVER_CONFIG_OPTION not in options
                else:
                    assert options[DRIVER_CONFIG_OPTION] == expected
                # Keys the driver does not own must still come through.
                assert options['APPLICATION_NAME'] == 'app'

    def test_application_info_cannot_override_the_driver_identity(self):
        """
        DRIVER_NAME and DRIVER_VERSION are driver-owned for the same reason as
        the two options above: they land in the same clients-table row, read by
        the same operator, and a spoofed value would misreport the driver for the
        life of the connection.

        They are the pair that made the ordering matter: _send_startup_message
        merges the application's options *after* its own literals, so before they
        were cleared here an application-supplied value won.
        """
        class SpoofingApplicationInfo(ApplicationInfoBase):
            def add_startup_options(self, options):
                options['DRIVER_NAME'] = 'not-the-driver'
                options['DRIVER_VERSION'] = '0.0.0'
                options['APPLICATION_NAME'] = 'app'

        options = self.startup_options(application_info=SpoofingApplicationInfo())

        assert options['DRIVER_NAME'] == DRIVER_NAME
        assert options['DRIVER_VERSION'] == DRIVER_VERSION
        # Keys the driver does not own must still come through.
        assert options['APPLICATION_NAME'] == 'app'

    def test_ignored_option_is_warned_about_once_per_cluster(self):
        """
        The offending key is on every connection of the cluster, since they share
        one application info object, so warning on each would mean
        hosts x shards + 1 lines per connect() and as many again on every pool
        replacement. The control connection, established once and before the
        pools, carries the warning; the rest stay at debug.
        """
        class SpoofingApplicationInfo(ApplicationInfoBase):
            def add_startup_options(self, options):
                options['DRIVER_NAME'] = 'not-the-driver'

        with self.assertLogs('cassandra.connection', level='DEBUG') as captured:
            self.startup_options(is_control_connection=True,
                                 application_info=SpoofingApplicationInfo())
        assert [r.getMessage() for r in captured.records if r.levelname == 'WARNING'] == [
            "Ignoring the application-supplied DRIVER_NAME startup option on 1.2.3.4:9042: "
            "the option is reserved for the driver"]

        with self.assertLogs('cassandra.connection', level='DEBUG') as captured:
            self.startup_options(application_info=SpoofingApplicationInfo())
        assert [r.levelname for r in captured.records if 'DRIVER_NAME' in r.getMessage()] == ['DEBUG']

    def test_application_info_cannot_override_the_cql_version(self):
        """
        CQL_VERSION is driver-owned as well, but needs no clearing: StartupMessage
        writes it after the options map. Pinned here so that the reason the key is
        absent from the cleared set stays true.
        """
        class SpoofingApplicationInfo(ApplicationInfoBase):
            def add_startup_options(self, options):
                options['CQL_VERSION'] = '9.9.9'

        c = Connection(DefaultEndPoint('1.2.3.4'),
                       application_info=SpoofingApplicationInfo())
        c._socket = Mock()
        c.send_msg = Mock()
        c.defunct = Mock()
        c._handle_options_response(
            SupportedMessage(cql_versions=['3.0.3'], options={'COMPRESSION': []}))
        c.defunct.assert_not_called()

        buf = BytesIO()
        c.send_msg.call_args[0][0].send_body(buf, c.protocol_version)
        buf.seek(0)
        assert read_stringmap(buf)['CQL_VERSION'] == '3.0.3'

    def test_driver_config_is_reported_on_the_control_connection(self):
        options = self.startup_options(is_control_connection=True,
                                       driver_config_reporter=StubReporter())

        assert options[DRIVER_CONFIG_OPTION] == StubReporter.REPORT

    def test_driver_config_is_not_reported_on_a_regular_connection(self):
        """
        The configuration is the same for every connection of a cluster, so only
        the control connection reports it; the pool connections still report the
        session id that ties them to it.
        """
        options = self.startup_options(session_id=self.SESSION_ID,
                                       driver_config_reporter=StubReporter())

        assert SESSION_ID_OPTION in options
        assert DRIVER_CONFIG_OPTION not in options

    def test_driver_config_is_not_reported_without_a_reporter(self):
        """
        A reporter left as None is how a Cluster with
        driver_config_reporting_enabled=False reaches its connections. The
        session id is documented not to be affected by that setting.
        """
        options = self.startup_options(is_control_connection=True,
                                       session_id=self.SESSION_ID)

        assert options[SESSION_ID_OPTION] == str(self.SESSION_ID)
        assert DRIVER_CONFIG_OPTION not in options

    def test_a_failing_reporter_does_not_break_the_handshake(self):
        """
        Reporting is a diagnostic aid: a reporter that cannot produce a report
        must leave the STARTUP frame otherwise intact rather than fail the
        connection.
        """
        options = self.startup_options(is_control_connection=True,
                                       session_id=self.SESSION_ID,
                                       driver_config_reporter=ThrowingReporter())

        assert DRIVER_CONFIG_OPTION not in options
        assert options[SESSION_ID_OPTION] == str(self.SESSION_ID)


@patch('cassandra.connection.ConnectionHeartbeat._raise_if_stopped')
class ConnectionHeartbeatTest(unittest.TestCase):

    @staticmethod
    def make_get_holders(len):
        holders = []
        for _ in range(len):
            holder = Mock()
            holder.get_connections = Mock(return_value=[])
            holders.append(holder)
        get_holders = Mock(return_value=holders)
        return get_holders

    def run_heartbeat(self, get_holders_fun, count=2, interval=0.05, timeout=0.05):
        ch = ConnectionHeartbeat(interval, get_holders_fun, timeout=timeout)
        # wait until the thread is started
        wait_until(lambda: get_holders_fun.call_count > 0, 0.01, 100)
        time.sleep(interval * (count-1))
        ch.stop()
        assert get_holders_fun.call_count

    def test_empty_connections(self, *args):
        """Verify repeated heartbeat visits to an empty holder."""
        count = 3
        get_holders = self.make_get_holders(1)
        holder = get_holders.return_value[0]
        visited = Event()

        def get_connections():
            """Signal after enough visits to the empty holder."""
            if holder.get_connections.call_count >= count:
                visited.set()
            return []

        holder.get_connections.side_effect = get_connections
        heartbeat = ConnectionHeartbeat(0.01, get_holders, timeout=0.05)
        try:
            # Observe holder visits instead of estimating them from a sleep.
            assert visited.wait(5), 'heartbeat did not visit the empty holder'
        finally:
            heartbeat.stop()

        assert get_holders.call_count >= count
        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)

    def test_idle_non_idle(self, *args):
        request_id = 999

        # connection.send_msg(OptionsMessage(), connection.get_request_id(), self._options_callback)
        def send_msg(msg, req_id, msg_callback):
            msg_callback(SupportedMessage([], {}))

        idle_connection = Mock(spec=Connection, host='localhost',
                               max_request_id=127,
                               lock=Lock(),
                               in_flight=0, is_idle=True,
                               is_defunct=False, is_closed=False,
                               get_request_id=lambda: request_id,
                               send_msg=Mock(side_effect=send_msg))
        non_idle_connection = Mock(spec=Connection, in_flight=0, is_idle=False, is_defunct=False, is_closed=False)

        get_holders = self.make_get_holders(1)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(idle_connection)
        holder.get_connections.return_value.append(non_idle_connection)

        self.run_heartbeat(get_holders)

        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)
        assert idle_connection.in_flight == 0
        assert non_idle_connection.in_flight == 0

        idle_connection.send_msg.assert_has_calls([call(ANY, request_id, ANY)] * get_holders.call_count)
        assert non_idle_connection.send_msg.call_count == 0

    def test_closed_defunct(self, *args):
        get_holders = self.make_get_holders(1)
        closed_connection = Mock(spec=Connection, in_flight=0, is_idle=False, is_defunct=False, is_closed=True)
        defunct_connection = Mock(spec=Connection, in_flight=0, is_idle=False, is_defunct=True, is_closed=False)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(closed_connection)
        holder.get_connections.return_value.append(defunct_connection)

        self.run_heartbeat(get_holders)

        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)
        assert closed_connection.in_flight == 0
        assert defunct_connection.in_flight == 0
        assert closed_connection.send_msg.call_count == 0
        assert defunct_connection.send_msg.call_count == 0

    def test_no_req_ids(self, *args):
        in_flight = 3

        get_holders = self.make_get_holders(1)
        max_connection = Mock(spec=Connection, host='localhost',
                              lock=Lock(),
                              max_request_id=in_flight - 1, in_flight=in_flight,
                              is_idle=True, is_defunct=False, is_closed=False,
                              is_control_connection=False)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(max_connection)

        self.run_heartbeat(get_holders)

        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)
        assert max_connection.in_flight == in_flight
        assert max_connection.send_msg.call_count == 0
        assert max_connection.send_msg.call_count == 0
        max_connection.defunct.assert_has_calls([call(ANY)] * get_holders.call_count)
        holder.return_connection.assert_has_calls(
            [call(max_connection, heartbeat_failed=True)] * get_holders.call_count)

    def test_control_connection_heartbeat_failure_uses_control_owner_api(self, *args):
        connection = Mock(spec=Connection, endpoint=DefaultEndPoint('localhost'),
                          lock=Lock(), max_request_id=0, in_flight=1,
                          is_idle=True, is_defunct=False, is_closed=False,
                          is_control_connection=True)
        get_holders = self.make_get_holders(1)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(connection)

        self.run_heartbeat(get_holders, count=1)

        connection.defunct.assert_called_with(ANY)
        holder.return_connection.assert_has_calls(
            [call(connection)] * get_holders.call_count)

    def test_heartbeat_future_releases_request_id_when_send_fails(self, *args):
        connection = Connection(DefaultEndPoint('1.2.3.4'))
        connection.push = Mock(side_effect=ConnectionException("write failed"))
        owner = Mock()
        initial_in_flight = connection.in_flight
        initial_request_ids = len(connection.request_ids)

        # HostConnection.return_connection releases the heartbeat's in-flight slot.
        def return_connection(conn):
            with conn.lock:
                conn.in_flight -= 1

        owner.return_connection.side_effect = return_connection

        future = HeartbeatFuture(connection, owner)

        with pytest.raises(ConnectionException):
            future.wait(timeout=0, original_timeout=0)

        owner.return_connection(connection)

        assert connection.in_flight == initial_in_flight
        assert len(connection.request_ids) == initial_request_ids
        assert not connection._requests

    def test_unexpected_response(self, *args):
        request_id = 999

        get_holders = self.make_get_holders(1)

        def send_msg(msg, req_id, msg_callback):
            msg_callback(object())

        connection = Mock(spec=Connection, host='localhost',
                          max_request_id=127,
                          lock=Lock(),
                          in_flight=0, is_idle=True,
                          is_defunct=False, is_closed=False,
                          is_control_connection=False,
                          get_request_id=lambda: request_id,
                          send_msg=Mock(side_effect=send_msg))
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(connection)

        self.run_heartbeat(get_holders)

        assert connection.in_flight == get_holders.call_count
        connection.send_msg.assert_has_calls([call(ANY, request_id, ANY)] * get_holders.call_count)
        connection.defunct.assert_has_calls([call(ANY)] * get_holders.call_count)
        exc = connection.defunct.call_args_list[0][0][0]
        assert isinstance(exc, ConnectionException)
        assertRegex(exc.args[0], r'^Received unexpected response to OptionsMessage.*')
        holder.return_connection.assert_has_calls(
            [call(connection, heartbeat_failed=True)] * get_holders.call_count)

    def test_timeout(self, *args):
        request_id = 999

        get_holders = self.make_get_holders(1)

        def send_msg(msg, req_id, msg_callback):
            pass

        # we used endpoint=X here because it's a mock and we need connection.endpoint to be set
        connection = Mock(spec=Connection, endpoint=DefaultEndPoint('localhost'),
                          max_request_id=127,
                          lock=Lock(),
                          in_flight=0, is_idle=True,
                          is_defunct=False, is_closed=False,
                          is_control_connection=False,
                          get_request_id=lambda: request_id,
                          send_msg=Mock(side_effect=send_msg))
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(connection)

        self.run_heartbeat(get_holders)

        assert connection.in_flight == get_holders.call_count
        connection.send_msg.assert_has_calls([call(ANY, request_id, ANY)] * get_holders.call_count)
        connection.defunct.assert_has_calls([call(ANY)] * get_holders.call_count)
        exc = connection.defunct.call_args_list[0][0][0]
        assert isinstance(exc, OperationTimedOut)
        assert exc.errors == 'Connection heartbeat timeout (total wait=0.05 seconds, this wait call=0.05 seconds)'
        assert exc.last_host == DefaultEndPoint('localhost')
        assert exc.timeout == 0.05
        assert isinstance(exc.in_flight, int)
        holder.return_connection.assert_has_calls(
            [call(connection, heartbeat_failed=True)] * get_holders.call_count)


class TimerTest(unittest.TestCase):

    def test_timer_collision(self):
        # simple test demonstrating #466
        # same timeout, comparison will defer to the Timer object itself
        t1 = Timer(0, lambda: None)
        t2 = Timer(0, lambda: None)
        t2.end = t1.end

        tm = TimerManager()
        tm.add_timer(t1)
        tm.add_timer(t2)
        # Prior to #466: "TypeError: unorderable types: Timer() < Timer()"
        tm.service_timeouts()


class AuthenticationTest(unittest.TestCase):

    def make_connection(self):
        connection = Connection(DefaultEndPoint('1.2.3.4'))
        connection._socket = Mock()
        connection.defunct = Mock()
        return connection

    def test_credentials_authentication_preserves_overloaded_error(self):
        connection = self.make_connection()
        overloaded = OverloadedErrorMessage(
            code=OverloadedErrorMessage.error_code,
            message='Too many authentication requests', info=None)

        connection._handle_startup_response(
            overloaded, did_authenticate=True)

        connection.defunct.assert_called_once()
        error = connection.defunct.call_args.args[0]
        assert error is overloaded
        assert not isinstance(error, AuthenticationFailed)

    def test_credentials_authentication_wraps_bad_credentials(self):
        connection = self.make_connection()
        bad_credentials = BadCredentials(
            code=BadCredentials.error_code, message='Bad credentials', info=None)

        connection._handle_startup_response(
            bad_credentials, did_authenticate=True)

        connection.defunct.assert_called_once()
        error = connection.defunct.call_args.args[0]
        assert isinstance(error, AuthenticationFailed)
        assert error is not bad_credentials

    def test_sasl_authentication_preserves_overloaded_error(self):
        connection = self.make_connection()
        overloaded = OverloadedErrorMessage(
            code=OverloadedErrorMessage.error_code,
            message='Too many authentication requests', info=None)

        connection._handle_auth_response(overloaded)

        connection.defunct.assert_called_once()
        error = connection.defunct.call_args.args[0]
        assert error is overloaded
        assert not isinstance(error, AuthenticationFailed)

    def test_sasl_authentication_wraps_bad_credentials(self):
        connection = self.make_connection()
        bad_credentials = BadCredentials(
            code=BadCredentials.error_code, message='Bad credentials', info=None)

        connection._handle_auth_response(bad_credentials)

        connection.defunct.assert_called_once()
        error = connection.defunct.call_args.args[0]
        assert isinstance(error, AuthenticationFailed)
        assert error is not bad_credentials


class TlsSessionResumptionTest(unittest.TestCase):
    """
    Connection-level wiring of :class:`~.SSLSessionCache`.  The end-to-end
    behaviour against a real TLS server lives in
    ``tests/unit/test_tls_resumption.py``.
    """

    def make_connection(self, endpoint=None, **kwargs):
        c = Connection(endpoint or DefaultEndPoint('1.2.3.4'), **kwargs)
        c._socket = Mock()
        return c

    def make_ssl_connection(self, cache=None, **kwargs):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        return context, self.make_connection(
            ssl_context=context,
            ssl_session_cache=SSLSessionCache() if cache is None else cache,
            **kwargs)

    def test_cache_is_used_with_a_supplied_ssl_context(self):
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)

        assert connection._ssl_session_cache is cache

    def test_cache_is_ignored_without_tls(self):
        connection = self.make_connection(ssl_session_cache=SSLSessionCache())

        assert connection._ssl_session_cache is None

    def test_cache_is_ignored_for_a_context_derived_from_ssl_options(self):
        # Each such connection builds its own SSLContext, and a session cannot
        # be replayed onto a different context, so there is nothing to cache.
        connection = self.make_connection(
            ssl_options={'ca_certs': None, 'check_hostname': False},
            ssl_session_cache=SSLSessionCache())

        assert connection.ssl_context is not None
        assert connection._ssl_session_cache is None

    def test_cache_is_ignored_when_the_reactor_cannot_resume(self):
        class NoResumptionConnection(Connection):
            supports_tls_session_resumption = False

        connection = NoResumptionConnection(
            DefaultEndPoint('1.2.3.4'),
            ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
            ssl_session_cache=SSLSessionCache())

        assert connection._ssl_session_cache is None

    def test_cache_key_separates_endpoints_and_contexts(self):
        context, connection = self.make_ssl_connection()
        other_endpoint_connection = self.make_connection(
            ssl_context=context, ssl_session_cache=connection._ssl_session_cache)
        other_endpoint_connection.endpoint = DefaultEndPoint('5.6.7.8')
        _, other_context_connection = self.make_ssl_connection()

        assert connection._tls_session_cache_key() == \
            (context, ('1.2.3.4', 9042), '1.2.3.4')
        assert connection._tls_session_cache_key() != \
            other_endpoint_connection._tls_session_cache_key()
        assert connection._tls_session_cache_key() != \
            other_context_connection._tls_session_cache_key()

    def test_cache_key_separates_verified_hostnames(self):
        # A resumed handshake sends no Certificate, so the name the peer was
        # verified against is never re-checked.  Two connections to one address
        # that verify different names must not share a session.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        one = self.make_connection(ssl_context=context,
                                   ssl_options={'server_hostname': 'one.example'},
                                   ssl_session_cache=SSLSessionCache())
        other = self.make_connection(ssl_context=context,
                                     ssl_options={'server_hostname': 'other.example'},
                                     ssl_session_cache=one._ssl_session_cache)

        assert one._tls_session_cache_key() != other._tls_session_cache_key()

    def test_cache_key_uses_the_name_wrap_socket_is_given(self):
        # The key has to be derived from the same value _wrap_socket_from_context
        # passes to wrap_socket, or the two can drift apart.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        connection = self.make_connection(ssl_context=context,
                                          ssl_options={'server_hostname': 'sni.example'},
                                          ssl_session_cache=SSLSessionCache())
        connection.ssl_context = Mock(check_hostname=False)

        connection._wrap_socket_from_context()

        _, kwargs = connection.ssl_context.wrap_socket.call_args
        assert kwargs['server_hostname'] == 'sni.example'
        assert connection._tls_session_cache_key()[2] == 'sni.example'

    def test_cache_key_falls_back_to_the_endpoint_address(self):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        checking = self.make_connection(ssl_context=context,
                                        ssl_session_cache=SSLSessionCache())
        context_without_checks = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context_without_checks.check_hostname = False
        not_checking = self.make_connection(ssl_context=context_without_checks,
                                           ssl_session_cache=SSLSessionCache())

        assert context.check_hostname is True
        assert checking._tls_session_cache_key()[2] == '1.2.3.4'
        # Nothing is verified, so there is no name to pin the session to.
        assert not_checking._tls_session_cache_key()[2] is None

    def test_cache_key_follows_an_endpoint_that_names_another_node(self):
        # A shard-aware connection reaches the same node on a different port,
        # and its endpoint carries that node's key
        # (HostConnection._get_shard_aware_endpoint), so both share a session.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        node = Connection(DefaultEndPoint('1.2.3.4', 9042), ssl_context=context,
                          ssl_session_cache=SSLSessionCache())
        alias = DefaultEndPoint('1.2.3.4', 19142)
        alias._tls_session_cache_key_override = node.endpoint.tls_session_cache_key
        shard_aware = Connection(alias, ssl_context=context,
                                 ssl_session_cache=node._ssl_session_cache)

        assert shard_aware._tls_session_cache_key() == node._tls_session_cache_key()

    def test_cache_key_without_an_override_follows_the_endpoint(self):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        node = Connection(DefaultEndPoint('1.2.3.4', 9042), ssl_context=context,
                          ssl_session_cache=SSLSessionCache())
        other_port = Connection(DefaultEndPoint('1.2.3.4', 19142), ssl_context=context,
                                ssl_session_cache=node._ssl_session_cache)

        assert other_port._tls_session_cache_key() != node._tls_session_cache_key()

    def test_restore_offers_the_cached_session(self):
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = object()
        cache.set(connection._tls_session_cache_key(), session)
        sock = Mock()

        connection._restore_tls_session(sock)

        assert sock.session is session
        # The session stays available for the next connection.
        assert cache.get(connection._tls_session_cache_key()) is session

    def test_restore_is_a_no_op_without_a_cached_session(self):
        _, connection = self.make_ssl_connection()
        sock = Mock(spec=[])

        connection._restore_tls_session(sock)

        assert not hasattr(sock, 'session')

    def test_restore_tolerates_a_rejected_session(self):
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        cache.set(connection._tls_session_cache_key(), object())
        sock = Mock()
        type(sock).session = property(
            lambda self: None,
            Mock(side_effect=ValueError("Session refers to a different SSLContext")))

        # A rejected session must cost a full handshake, not the connection.
        connection._restore_tls_session(sock)

    def test_discard_without_having_offered_anything_keeps_the_cache(self):
        # Reached when there was nothing cached to offer, or when setting the
        # session on the socket was refused.  Passing no session to discard()
        # would tell it to drop whatever is there, which may be one a sibling
        # connection stored while this one was failing.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        cache.set(connection._tls_session_cache_key(), 'stored-by-a-sibling')

        connection._discard_tls_session()

        assert cache.get(connection._tls_session_cache_key()) == 'stored-by-a-sibling'

    def test_discard_after_a_refused_session_keeps_the_cache(self):
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        cache.set(connection._tls_session_cache_key(), 'the-only-session')
        connection._set_tls_session = Mock(side_effect=ValueError('refused'))

        connection._restore_tls_session(Mock())
        connection._discard_tls_session()

        assert cache.get(connection._tls_session_cache_key()) == 'the-only-session'

    def test_an_alternate_listener_does_not_retract_the_nodes_session(self):
        # The shard-aware endpoint borrows the node's key so it can resume what
        # the node established.  A failure there is not grounds for dropping
        # that entry: the node's other pools and its control connection resume
        # from it, and a pool filling against this listener would drop it again
        # on every retry.
        cache = SSLSessionCache()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        node = DefaultEndPoint('1.2.3.4', 9042)
        alias = copy.copy(node)
        alias._port = 19142
        alias._tls_session_cache_key_override = node.tls_session_cache_key

        owner = self.make_connection(endpoint=node, ssl_context=context,
                                     ssl_session_cache=cache)
        listener = self.make_connection(endpoint=alias, ssl_context=context,
                                        ssl_session_cache=cache)
        assert listener._tls_session_cache_key() == owner._tls_session_cache_key()
        session = Mock(has_ticket=True, id=b'\x01' * 32)
        cache.set(owner._tls_session_cache_key(), session, lifetime=3600)

        listener._tls_session_offered = session
        listener._discard_tls_session()

        assert cache.get(owner._tls_session_cache_key()) is session

        # The endpoint that owns the key still retracts, so a session that
        # really cannot resume is not kept for ever.
        owner._tls_session_offered = session
        owner._discard_tls_session()

        assert cache.get(owner._tls_session_cache_key()) is None

    def test_store_caches_a_session_carrying_a_ticket(self):
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=True, id=b'', ticket_lifetime_hint=7200,
                       time=time.time(), timeout=7200)
        connection._socket.session = session

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is session

    def test_store_caches_a_session_carrying_only_an_id(self):
        # Below TLS 1.3 a session id is offerable on its own, whether or not
        # the server turns out to honour it.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=False, id=b'\x01' * 32, ticket_lifetime_hint=0,
                       time=time.time(), timeout=7200)
        connection._socket.session = session

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is session

    def test_store_skips_a_tls13_ticket_with_a_zero_lifetime(self):
        # RFC 8446 4.6.1: a ticket announced with a lifetime of zero is to be
        # discarded immediately.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        connection._socket.session = Mock(has_ticket=True, id=b'x' * 32,
                                          ticket_lifetime_hint=0,
                                          time=time.time(), timeout=7200)
        connection._socket.version.return_value = 'TLSv1.3'

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is None

    def test_store_keeps_a_tls12_ticket_with_an_unspecified_lifetime(self):
        # RFC 5077 3.3 reserves a zero hint for "lifetime unspecified" and
        # leaves retention to local policy, so the ticket is still usable and
        # the local timeout is what there is to go on.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=True, id=b'x' * 32, ticket_lifetime_hint=0,
                       time=time.time(), timeout=300)
        connection._socket.session = session
        connection._socket.version.return_value = 'TLSv1.2'

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is session

    def test_store_caps_the_lifetime_at_seven_days(self):
        # RFC 8446 4.6.1: no ticket may be kept longer than 7 days, whatever
        # lifetime the server asked for.
        _, connection = self.make_ssl_connection()
        connection._ssl_session_cache.set = Mock()
        connection._socket.session = Mock(has_ticket=True, id=b'',
                                          ticket_lifetime_hint=30 * 24 * 3600,
                                          time=time.time(), timeout=7200)

        connection._store_tls_session()

        _, kwargs = connection._ssl_session_cache.set.call_args
        lifetime = kwargs.get('lifetime', connection._ssl_session_cache.set.call_args[0][-1])
        assert 7 * 24 * 3600 - 5 < lifetime <= 7 * 24 * 3600

    def test_store_uses_the_announced_ticket_lifetime_not_the_local_timeout(self):
        # SSLSession.timeout is the local context default and says nothing about
        # what the peer will still accept.
        _, connection = self.make_ssl_connection()
        connection._ssl_session_cache.set = Mock()
        connection._socket.session = Mock(has_ticket=True, id=b'',
                                          ticket_lifetime_hint=60,
                                          time=time.time(), timeout=7200)

        connection._store_tls_session()

        lifetime = connection._ssl_session_cache.set.call_args[0][-1]
        assert 55 < lifetime <= 60

    def test_store_ignores_the_sessions_wall_clock_stamp(self):
        # SSLSession.time is wall clock, so reducing the lifetime by
        # time.time() - session.time would let a clock step landing between the
        # handshake and the store decide the answer.  The age is taken from a
        # monotonic mark instead, which these connections never set, so the
        # announced lifetime comes through whole whatever the stamp says.
        for stamp in (time.time() - 10_000, time.time() + 10_000, 0):
            _, connection = self.make_ssl_connection()
            connection._ssl_session_cache.set = Mock()
            connection._socket.session = Mock(has_ticket=True, id=b'',
                                              ticket_lifetime_hint=100,
                                              time=stamp, timeout=7200)

            connection._store_tls_session()

            lifetime = connection._ssl_session_cache.set.call_args[0][-1]
            assert lifetime == 100, stamp

    def test_store_charges_the_ticket_for_the_time_since_the_handshake(self):
        # The peer issued it during the handshake; the store happens a startup
        # exchange and perhaps an authentication later, and that time is the
        # peer's to spend, not the entry's.
        _, connection = self.make_ssl_connection()
        connection._ssl_session_cache.set = Mock()
        connection._socket.session = Mock(has_ticket=True, id=b'\x01' * 32,
                                          ticket_lifetime_hint=7200,
                                          time=time.time(), timeout=7200)
        connection._tls_handshake_began_at = time.monotonic() - 100

        connection._store_tls_session()

        lifetime = connection._ssl_session_cache.set.call_args[0][-1]
        assert 7099 < lifetime <= 7100

    def test_store_skips_a_ticket_that_expired_before_it_could_be_cached(self):
        # A short-lived ticket and a slow startup leave nothing worth keeping.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        connection._socket.session = Mock(has_ticket=True, id=b'\x01' * 32,
                                          ticket_lifetime_hint=30,
                                          time=time.time(), timeout=7200)
        connection._tls_handshake_began_at = time.monotonic() - 60

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is None

    def test_store_skips_an_id_only_session_with_a_zero_timeout(self):
        # The only way a lifetime can be nothing once the announced one is
        # taken whole.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        connection._socket.session = Mock(has_ticket=False, id=b'x' * 32,
                                          ticket_lifetime_hint=0,
                                          time=time.time(), timeout=0)

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is None

    def test_store_falls_back_to_the_timeout_for_an_id_only_session(self):
        # A session that resumes by id carries no announced lifetime, so the
        # local timeout is all there is to go on.
        _, connection = self.make_ssl_connection()
        connection._ssl_session_cache.set = Mock()
        connection._socket.session = Mock(has_ticket=False, id=b'x' * 32,
                                          ticket_lifetime_hint=0,
                                          time=time.time(), timeout=300)

        connection._store_tls_session()

        lifetime = connection._ssl_session_cache.set.call_args[0][-1]
        assert 295 < lifetime <= 300

    def test_store_hands_the_cache_the_session_that_was_offered(self):
        # What this connection offered is half of the decision the cache makes,
        # so it has to reach it: without it, a connection whose entry was
        # dropped meanwhile re-creates it with a fresh full lifetime, on a
        # session the peer issued long enough ago to have expired.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=True, id=b'\x01' * 32, ticket_lifetime_hint=7200,
                       time=time.time(), timeout=7200)
        connection._socket.session = session
        # The state a resumed connection is in by the time it stores: it
        # offered this session, and the entry has since gone.
        connection._tls_session_offered = session

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is None
        assert len(cache) == 0

    def test_store_skips_an_id_only_session_on_tls13(self):
        # TLS 1.3 resumes only from a ticket, so an id on its own is nothing to
        # offer however it got there.  OpenSSL reports no id until a ticket has
        # been read, so this state does not arise with it -- see
        # test_the_session_is_only_stored_once_the_ticket_has_arrived in
        # tests/unit/test_tls_resumption.py, which holds that against a real
        # server -- and the rule is asserted here so it does not rest on that.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        connection._socket.session = Mock(has_ticket=False, id=b'\x01' * 32,
                                          ticket_lifetime_hint=0,
                                          time=time.time(), timeout=7200)
        connection._socket.version.return_value = 'TLSv1.3'

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) is None

    def test_store_skips_a_session_with_nothing_to_offer(self):
        # This is a TLS 1.3 session read before the server's NewSessionTicket
        # has arrived: no ticket and no id, so it could never resume and must
        # not displace a usable entry.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        cache.set(connection._tls_session_cache_key(), 'earlier-session')
        connection._socket.session = Mock(has_ticket=False, id=b'')

        connection._store_tls_session()

        assert cache.get(connection._tls_session_cache_key()) == 'earlier-session'

    def test_store_tolerates_a_failure(self):
        _, connection = self.make_ssl_connection()
        connection._ssl_session_cache.set = Mock(side_effect=RuntimeError('boom'))
        connection._socket.session = Mock(has_ticket=True, id=b'',
                                          ticket_lifetime_hint=7200,
                                          time=time.time(), timeout=7200)

        # _store_tls_session runs inside @defunct_on_error-wrapped handlers;
        # a caching failure must never take the connection down.
        connection._store_tls_session()

        # Asserted so the failure has to come from the cache: a session the
        # accessors choke on would raise before ever reaching it, and the test
        # would pass without covering what it names.
        connection._ssl_session_cache.set.assert_called_once()

    def test_store_is_a_no_op_without_a_cache(self):
        connection = self.make_connection()

        connection._store_tls_session()

    def test_the_accessors_are_the_whole_reactor_specific_surface(self):
        # A reactor that establishes TLS by other means than an ssl.SSLSocket
        # has no socket to read a session, a ticket or a version off, and
        # reimplements the three accessors instead.  Nothing else in the policy
        # may reach for a socket, so this connection deliberately has none:
        # anything that did would come back with no session cached and none
        # offered.
        session = Mock(has_ticket=True, id=b'\x01' * 32,
                       ticket_lifetime_hint=0, time=time.time(), timeout=7200)

        class OwnTransport(Connection):
            offered = None

            def _set_tls_session(self, sock, restored):
                self.offered = restored

            def _get_resumable_tls_session(self):
                return session

            def _tls_negotiated_version(self):
                # A zero ticket lifetime means "unspecified" here, not
                # "discard", so the session is cached with the local timeout.
                return 'TLSv1.2'

        cache = SSLSessionCache()
        connection = OwnTransport(
            DefaultEndPoint('1.2.3.4'),
            ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
            ssl_session_cache=cache)

        connection._store_tls_session()
        assert cache.get(connection._tls_session_cache_key()) is session

        connection._restore_tls_session(sock=None)
        assert connection.offered is session

    def test_a_tls_failure_in_the_reactor_drops_the_session_it_offered(self):
        # ssl_options may carry do_handshake_on_connect=False, which leaves the
        # handshake to the first read or write: the failure then arrives at
        # defunct() rather than at _connect_socket, and would otherwise leave
        # the session to be offered again by every later connection.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=True, id=b'\x01' * 32, ticket_lifetime_hint=7200,
                       time=time.time(), timeout=7200)
        cache.set(connection._tls_session_cache_key(), session, lifetime=7200)
        connection._tls_session_offered = session
        connection.close = Mock()

        connection.defunct(ssl.SSLError('handshake failure'))

        assert cache.get(connection._tls_session_cache_key()) is None

    def test_a_connection_that_started_up_retracts_nothing_later(self):
        # Storing is the point the TLS handshake is known to have stood, so
        # what was offered stops being in flight there.  A TLS error long
        # afterwards says nothing about a session that already worked.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=True, id=b'\x01' * 32, ticket_lifetime_hint=7200,
                       time=time.time(), timeout=7200)
        cache.set(connection._tls_session_cache_key(), session, lifetime=7200)
        connection._socket.session = session
        connection._tls_session_offered = session
        connection._store_tls_session()
        assert connection._tls_session_offered is None
        connection.close = Mock()

        connection.defunct(ssl.SSLError('much later'))

        assert cache.get(connection._tls_session_cache_key()) is session

    def test_a_non_tls_failure_in_the_reactor_keeps_the_session(self):
        # A reset or refused connection says nothing about the session, and
        # dropping it would cost a later connection a full handshake.
        cache = SSLSessionCache()
        _, connection = self.make_ssl_connection(cache)
        session = Mock(has_ticket=True, id=b'\x01' * 32, ticket_lifetime_hint=7200,
                       time=time.time(), timeout=7200)
        cache.set(connection._tls_session_cache_key(), session, lifetime=7200)
        connection._tls_session_offered = session
        connection.close = Mock()

        connection.defunct(OSError('connection reset'))

        assert cache.get(connection._tls_session_cache_key()) is session

    def test_session_is_stored_once_the_connection_is_ready(self):
        _, connection = self.make_ssl_connection()
        connection._compressor = None
        connection._store_tls_session = Mock()
        connection.defunct = Mock()

        connection._handle_startup_response(ReadyMessage())

        connection.defunct.assert_not_called()
        connection._store_tls_session.assert_called_once_with()

    def test_session_is_stored_once_authentication_succeeds(self):
        _, connection = self.make_ssl_connection()
        connection._compressor = None
        connection._store_tls_session = Mock()
        connection.authenticator = Mock()
        connection.defunct = Mock()

        connection._handle_auth_response(AuthSuccessMessage(token=None))

        connection.defunct.assert_not_called()
        connection._store_tls_session.assert_called_once_with()


class DefaultEndPointTest(unittest.TestCase):

    def test_default_endpoint_properties(self):
        endpoint = DefaultEndPoint('10.0.0.1')
        assert endpoint.address == '10.0.0.1'
        assert endpoint.port == 9042
        assert str(endpoint) == '10.0.0.1:9042'

        endpoint = DefaultEndPoint('10.0.0.1', 8888)
        assert endpoint.address == '10.0.0.1'
        assert endpoint.port == 8888
        assert str(endpoint) == '10.0.0.1:8888'

    def test_endpoint_equality(self):
        assert DefaultEndPoint('10.0.0.1') == DefaultEndPoint('10.0.0.1')

        assert DefaultEndPoint('10.0.0.1') == DefaultEndPoint('10.0.0.1', 9042)

        assert DefaultEndPoint('10.0.0.1') != DefaultEndPoint('10.0.0.2')

        assert DefaultEndPoint('10.0.0.1') != DefaultEndPoint('10.0.0.1', 0000)

    def test_endpoint_resolve(self):
        assert DefaultEndPoint('10.0.0.1').resolve() == ('10.0.0.1', 9042)

        assert DefaultEndPoint('10.0.0.1', 3232).resolve() == ('10.0.0.1', 3232)


class TestShardawarePortGenerator(unittest.TestCase):
    @patch('random.randrange')
    def test_generate_ports_basic(self, mock_randrange):
        mock_randrange.return_value = 10005
        gen = ShardAwarePortGenerator(10000, 10020)
        ports = list(itertools.islice(gen.generate(shard_id=1, total_shards=3), 5))

        # Starting from aligned 10005 + shard_id (1), step by 3
        assert ports == [10006, 10009, 10012, 10015, 10018]

    @patch('random.randrange')
    def test_wraps_around_to_start(self, mock_randrange):
        mock_randrange.return_value = 10008
        gen = ShardAwarePortGenerator(10000, 10020)
        ports = list(itertools.islice(gen.generate(shard_id=2, total_shards=4), 5))

        # Expected wrap-around from start_port after end_port is exceeded
        assert ports == [10010, 10014, 10018, 10002, 10006]

    @patch('random.randrange')
    def test_all_ports_have_correct_modulo(self, mock_randrange):
        mock_randrange.return_value = 10012
        total_shards = 5
        shard_id = 3
        gen = ShardAwarePortGenerator(10000, 10020)

        for port in gen.generate(shard_id=shard_id, total_shards=total_shards):
            assert port % total_shards == shard_id

    @patch('random.randrange')
    def test_generate_is_repeatable_with_same_mock(self, mock_randrange):
        mock_randrange.return_value = 10010
        gen = ShardAwarePortGenerator(10000, 10020)

        first_run = list(itertools.islice(gen.generate(0, 2), 5))
        second_run = list(itertools.islice(gen.generate(0, 2), 5))

        assert first_run == second_run


class FactoryCloseRaceTest(unittest.TestCase):
    """Tests for Connection.factory() handling connections closed during setup."""

    def _make_fake_connection_class(self, is_closed=False, is_defunct=False, last_error=None):
        """Create a fake connection class whose __init__ sets up minimal state
        needed by factory() without actually connecting to anything."""
        from threading import Event

        class FakeConnection(Connection):
            def __init__(self, endpoint, *args, **kwargs):  # noqa - intentionally skips super().__init__
                self.connected_event = Event()
                self.connected_event.set()
                self.is_closed = is_closed
                self.is_defunct = is_defunct
                self.is_unsupported_proto_version = False
                self.last_error = last_error
                self.endpoint = endpoint

        return FakeConnection

    def test_factory_raises_on_closed_during_setup(self):
        FakeConn = self._make_fake_connection_class(is_closed=True)
        with pytest.raises(ConnectionShutdown, match="closed during setup"):
            FakeConn.factory(DefaultEndPoint('1.2.3.4'), timeout=5)

    def test_factory_raises_on_defunct_during_setup(self):
        FakeConn = self._make_fake_connection_class(is_defunct=True)
        with pytest.raises(ConnectionShutdown, match="closed during setup"):
            FakeConn.factory(DefaultEndPoint('1.2.3.4'), timeout=5)

    def test_factory_returns_conn_when_connected_normally(self):
        FakeConn = self._make_fake_connection_class(is_closed=False, is_defunct=False)
        result = FakeConn.factory(DefaultEndPoint('1.2.3.4'), timeout=5)
        assert result is not None
        assert not result.is_closed
        assert not result.is_defunct
