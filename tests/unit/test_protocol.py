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

import io
import itertools
import struct
import unittest

from typing import ClassVar
from unittest.mock import Mock, patch

from cassandra import ConsistencyLevel, ProtocolVersion, UnsupportedOperation
from cassandra.protocol import (
    PrepareMessage, QueryMessage, ExecuteMessage,
    BatchMessage, StartupMessage, OptionsMessage, RegisterMessage,
    AuthResponseMessage, ProtocolHandler, _MessageType,
    ResultMessage, RESULT_KIND_ROWS,
    _UNSET_VALUE, write_value, write_byte, write_short, write_longstring,
    write_consistency_level, write_int, write_long, write_string, write_uint,
    _VALUES_FLAG, _WRITE_QUERY_PARAMS_DIRECT_THRESHOLD,
    _WRITE_QUERY_PARAMS_FLUSH_THRESHOLD,
    _WITH_SERIAL_CONSISTENCY_FLAG, _PROTOCOL_TIMESTAMP_FLAG, _WITH_KEYSPACE_FLAG
)
from cassandra.protocol_features import ProtocolFeatures
from cassandra.query import BatchType
from cassandra.marshal import int32_pack, uint16_pack, uint32_pack, v3_header_pack
import pytest


class MessageTest(unittest.TestCase):

    def test_prepare_message(self):
        """
        Test to check the appropriate calls are made

        @since 3.9
        @jira_ticket PYTHON-713
        @expected_result the values are correctly written

        @test_category connection
        """
        message = PrepareMessage("a")
        io = Mock()

        message.send_body(io, 4)
        self._check_calls(io, [(b'\x00\x00\x00\x01',), (b'a',)])

        io.reset_mock()
        message.send_body(io, 5)

        self._check_calls(io, [(b'\x00\x00\x00\x01',), (b'a',), (b'\x00\x00\x00\x00',)])

    def test_execute_message(self):
        message = ExecuteMessage('1', [], 4)
        io = Mock()

        message.send_body(io, 4)
        self._check_calls(io, [(b'\x00\x01',), (b'1',), (b'\x00\x04',), (b'\x01',), (b'\x00\x00',)])

        io.reset_mock()
        message.result_metadata_id = 'foo'
        message.send_body(io, 5)

        self._check_calls(io, [(b'\x00\x01',), (b'1',),
                               (b'\x00\x03',), (b'foo',),
                               (b'\x00\x04',),
                               (b'\x00\x00\x00\x01',), (b'\x00\x00',)])

    def test_execute_message_skip_meta_flag_with_extension(self):
        """
        skip_meta=True must set _SKIP_METADATA_FLAG (0x02) in the flags byte when
        the connection negotiated SCYLLA_USE_METADATA_ID, and the metadata id
        field must be written on the wire.
        """
        message = ExecuteMessage('1', [], 4, skip_meta=True, result_metadata_id=b'foo')
        mock_io = Mock()

        message.send_body(mock_io, 4, ProtocolFeatures(use_metadata_id=True))
        # flags byte should be VALUES_FLAG | SKIP_METADATA_FLAG = 0x01 | 0x02 = 0x03
        self._check_calls(mock_io, [(b'\x00\x01',), (b'1',),
                                    (b'\x00\x03',), (b'foo',),
                                    (b'\x00\x04',), (b'\x03',), (b'\x00\x00',)])

    def test_execute_message_skip_meta_suppressed_without_extension(self):
        """
        skip_meta=True must NOT reach the wire on a pre-v5 connection that did not
        negotiate SCYLLA_USE_METADATA_ID: without the metadata-id mechanism, a
        schema change after PREPARE would leave the driver decoding rows with
        stale cached metadata. The metadata id field must not be written either.
        """
        message = ExecuteMessage('1', [], 4, skip_meta=True, result_metadata_id=b'foo')
        mock_io = Mock()

        message.send_body(mock_io, 4)
        # flags byte contains only VALUES_FLAG; no metadata id field
        self._check_calls(mock_io, [(b'\x00\x01',), (b'1',), (b'\x00\x04',), (b'\x01',), (b'\x00\x00',)])

    def test_execute_message_v5_native_skip_meta_not_set(self):
        """
        On a native protocol v5 connection (no Scylla extension), skip_meta=True must
        NOT set _SKIP_METADATA_FLAG. Upstream never emitted the flag on any version, and
        this PR keeps native v5 byte-identical to upstream — enabling skip on native v5 is
        a separate, out-of-scope behavior change. The metadata id field is still written
        (it is part of the v5 EXECUTE frame layout), so only VALUES_FLAG is set.
        """
        message = ExecuteMessage('1', [], 4, skip_meta=True)
        mock_io = Mock()

        message.send_body(mock_io, 5)
        # v5 wire layout:
        #   query_id:           short(1) + b'1'
        #   result_metadata_id: short(0) + b''  (sentinel — None on init)
        #   consistency:        short(4) = ONE
        #   flags (4-byte int): VALUES_FLAG(0x01) only — skip is NOT set on native v5
        #   param count:        short(0)
        self._check_calls(mock_io, [
            (b'\x00\x01',), (b'1',),
            (b'\x00\x00',), (b'',),
            (b'\x00\x04',),
            (b'\x00\x00\x00\x01',), (b'\x00\x00',),
        ])

    def test_execute_message_v5_with_extension_sets_skip_flag(self):
        """
        skip is extension-driven, not version-driven: on a v5 connection that ALSO
        negotiated SCYLLA_USE_METADATA_ID, skip_meta=True does set _SKIP_METADATA_FLAG.
        This also confirms _SKIP_METADATA_FLAG actually reaches the wire (it was dead code
        upstream) whenever the extension gates it on.
        """
        message = ExecuteMessage('1', [], 4, skip_meta=True)
        mock_io = Mock()

        message.send_body(mock_io, 5, ProtocolFeatures(use_metadata_id=True))
        # flags (4-byte int): VALUES_FLAG(0x01) | SKIP_METADATA_FLAG(0x02) = 0x03
        self._check_calls(mock_io, [
            (b'\x00\x01',), (b'1',),
            (b'\x00\x00',), (b'',),
            (b'\x00\x04',),
            (b'\x00\x00\x00\x03',), (b'\x00\x00',),
        ])

    def test_execute_message_scylla_metadata_id_v4(self):
        """result_metadata_id should be written on protocol v4 when the connection negotiated the Scylla extension."""
        message = ExecuteMessage('1', [], 4, result_metadata_id=b'foo')
        mock_io = Mock()

        message.send_body(mock_io, 4, ProtocolFeatures(use_metadata_id=True))
        # metadata_id written before query params (same position as v5)
        self._check_calls(mock_io, [(b'\x00\x01',), (b'1',),
                                    (b'\x00\x03',), (b'foo',),
                                    (b'\x00\x04',), (b'\x01',), (b'\x00\x00',)])

    def test_execute_message_scylla_metadata_id_none_writes_sentinel(self):
        """
        When the connection negotiated the extension but result_metadata_id is None
        (e.g. LWT statement or mixed cluster), send_body must still write the field
        as an empty string sentinel (\\x00\\x00) so the frame layout matches what
        the server expects.
        """
        message = ExecuteMessage('1', [], 4)
        # result_metadata_id intentionally left as None
        mock_io = Mock()

        message.send_body(mock_io, 4, ProtocolFeatures(use_metadata_id=True))
        # empty sentinel: \x00\x00 (zero-length short) + b'' (zero bytes), then normal query params
        self._check_calls(mock_io, [(b'\x00\x01',), (b'1',),
                                    (b'\x00\x00',), (b'',),
                                    (b'\x00\x04',), (b'\x01',), (b'\x00\x00',)])

    def test_execute_message_v5_metadata_id_none_writes_sentinel(self):
        """
        On protocol v5, result_metadata_id is always written (uses_prepared_metadata).
        When result_metadata_id is None (e.g. LWT statement or mixed cluster where the
        statement was prepared before the extension was active), send_body must write an
        empty sentinel instead of crashing with TypeError.
        """
        message = ExecuteMessage('1', [], 4)
        # result_metadata_id intentionally left as None; use_metadata_id stays False (v5 native path)
        mock_io = Mock()

        message.send_body(mock_io, 5)
        # v5 always writes metadata_id: None → empty sentinel \x00\x00 + b'', then query params
        # v5 uses 4-byte flags: VALUES_FLAG = \x00\x00\x00\x01
        self._check_calls(mock_io, [(b'\x00\x01',), (b'1',),
                                    (b'\x00\x00',), (b'',),
                                    (b'\x00\x04',),
                                    (b'\x00\x00\x00\x01',), (b'\x00\x00',)])

    def test_recv_results_prepared_scylla_extension_reads_metadata_id(self):
        """
        When use_metadata_id is True (Scylla extension), result_metadata_id must be
        read from the PREPARE response even for protocol v4.
        """
        # Build a minimal valid PREPARE response binary (no bind/result columns):
        #   query_id:          short(2) + b'ab'
        #   result_metadata_id: short(3) + b'xyz'  <-- only present when extension active
        #   prepared flags:    int(1) = global_tables_spec
        #   colcount:          int(0)
        #   num_pk_indexes:    int(0)
        #   ksname:            short(2) + b'ks'
        #   cfname:            short(2) + b'tb'
        #   result flags:      int(4) = no_metadata
        #   result colcount:   int(0)
        buf = io.BytesIO(
            struct.pack('>H', 2) + b'ab'   # query_id
            + struct.pack('>H', 3) + b'xyz'  # result_metadata_id
            + struct.pack('>i', 1)           # prepared flags: global_tables_spec
            + struct.pack('>i', 0)           # colcount = 0
            + struct.pack('>i', 0)           # num_pk_indexes = 0
            + struct.pack('>H', 2) + b'ks'  # ksname
            + struct.pack('>H', 2) + b'tb'  # cfname
            + struct.pack('>i', 4)           # result flags: no_metadata
            + struct.pack('>i', 0)           # result colcount = 0
        )

        features_with_extension = ProtocolFeatures(use_metadata_id=True)
        msg = ResultMessage(kind=4)  # RESULT_KIND_PREPARED = 4
        msg.recv_results_prepared(buf, protocol_version=4,
                                  protocol_features=features_with_extension,
                                  user_type_map={})
        assert msg.query_id == b'ab'
        assert msg.result_metadata_id == b'xyz'

    def test_recv_results_prepared_no_extension_skips_metadata_id(self):
        """
        Without use_metadata_id, result_metadata_id must NOT be read on protocol v4.
        The buffer must NOT contain a metadata_id field.
        """
        buf = io.BytesIO(
            struct.pack('>H', 2) + b'ab'   # query_id
            # no result_metadata_id
            + struct.pack('>i', 1)           # prepared flags: global_tables_spec
            + struct.pack('>i', 0)           # colcount = 0
            + struct.pack('>i', 0)           # num_pk_indexes = 0
            + struct.pack('>H', 2) + b'ks'  # ksname
            + struct.pack('>H', 2) + b'tb'  # cfname
            + struct.pack('>i', 4)           # result flags: no_metadata
            + struct.pack('>i', 0)           # result colcount = 0
        )

        features_without_extension = ProtocolFeatures(use_metadata_id=False)
        msg = ResultMessage(kind=4)
        msg.recv_results_prepared(buf, protocol_version=4,
                                  protocol_features=features_without_extension,
                                  user_type_map={})
        assert msg.query_id == b'ab'
        assert msg.result_metadata_id is None

    def test_recv_results_prepared_v5_reads_metadata_id(self):
        """
        On protocol v5, ProtocolVersion.uses_prepared_metadata() is True, so
        result_metadata_id must be read from the PREPARE response even when
        use_metadata_id is False (native v5 path, not the Scylla extension).
        """
        buf = io.BytesIO(
            struct.pack('>H', 2) + b'ab'   # query_id
            + struct.pack('>H', 3) + b'xyz'  # result_metadata_id (always present on v5)
            + struct.pack('>i', 1)           # prepared flags: global_tables_spec
            + struct.pack('>i', 0)           # colcount = 0
            + struct.pack('>i', 0)           # num_pk_indexes = 0
            + struct.pack('>H', 2) + b'ks'  # ksname
            + struct.pack('>H', 2) + b'tb'  # cfname
            + struct.pack('>i', 4)           # result flags: no_metadata
            + struct.pack('>i', 0)           # result colcount = 0
        )

        features_no_extension = ProtocolFeatures(use_metadata_id=False)
        msg = ResultMessage(kind=4)  # RESULT_KIND_PREPARED = 4
        msg.recv_results_prepared(buf, protocol_version=5,
                                  protocol_features=features_no_extension,
                                  user_type_map={})
        assert msg.query_id == b'ab'
        assert msg.result_metadata_id == b'xyz'

    def test_recv_results_metadata_reads_metadata_id_on_change(self):
        """
        When _METADATA_ID_FLAG (0x0008) is set in a ROWS result,
        recv_results_metadata must read and store the new result_metadata_id
        sent by the server (METADATA_CHANGED signal), and still populate
        column_metadata normally.
        """
        # Wire layout for a ROWS result with METADATA_CHANGED:
        #   flags:             int(0x0008)  = _METADATA_ID_FLAG
        #   colcount:          int(0)
        #   result_metadata_id: short(4) + b'new1'
        # (no columns — colcount=0 — to keep the buffer minimal)
        buf = io.BytesIO(
            struct.pack('>i', 0x0008)          # flags: METADATA_ID_FLAG
            + struct.pack('>i', 0)             # colcount = 0
            + struct.pack('>H', 4) + b'new1'   # result_metadata_id = b'new1'
        )
        msg = ResultMessage(kind=RESULT_KIND_ROWS)
        msg.recv_results_metadata(buf, user_type_map={})
        assert msg.result_metadata_id == b'new1'
        assert msg.column_metadata == []

    def test_recv_results_metadata_no_metadata_flag_skips_metadata_id(self):
        """
        When _NO_METADATA_FLAG (0x0004) is set, recv_results_metadata returns
        early and must NOT read or set result_metadata_id, even if the caller
        mistakenly sets _METADATA_ID_FLAG alongside it.
        """
        # flags = _NO_METADATA_FLAG (0x0004), colcount = 0
        buf = io.BytesIO(
            struct.pack('>i', 0x0004)  # flags: NO_METADATA
            + struct.pack('>i', 0)     # colcount = 0
        )
        msg = ResultMessage(kind=RESULT_KIND_ROWS)
        msg.recv_results_metadata(buf, user_type_map={})
        # recv_results_metadata returns early on NO_METADATA; result_metadata_id
        # must never be set as an instance attribute (it is not a class default).
        # column_metadata is a class attribute defaulting to None and must remain so.
        assert not hasattr(msg, 'result_metadata_id')
        assert msg.column_metadata is None

    def test_query_message(self):
        """
        Test to check the appropriate calls are made

        @since 3.9
        @jira_ticket PYTHON-713
        @expected_result the values are correctly written

        @test_category connection
        """
        message = QueryMessage("a", 3)
        io = Mock()

        message.send_body(io, 4)
        self._check_calls(io, [(b'\x00\x00\x00\x01',), (b'a',), (b'\x00\x03',), (b'\x00',)])

        io.reset_mock()
        message.send_body(io, 5)
        self._check_calls(io, [(b'\x00\x00\x00\x01',), (b'a',), (b'\x00\x03',), (b'\x00\x00\x00\x00',)])

    def _check_calls(self, io, expected):
        assert tuple(c[1] for c in io.write.mock_calls) == tuple(expected)

    def test_prepare_flag(self):
        """
        Test to check the prepare flag is properly set, This should only happen for V5 at the moment.

        @since 3.9
        @jira_ticket PYTHON-694, PYTHON-713
        @expected_result the values are correctly written

        @test_category connection
        """
        message = PrepareMessage("a")
        io = Mock()
        for version in ProtocolVersion.SUPPORTED_VERSIONS:
            message.send_body(io, version)
            if ProtocolVersion.uses_prepare_flags(version):
                assert len(io.write.mock_calls) == 3
            else:
                assert len(io.write.mock_calls) == 2
            io.reset_mock()

    def test_prepare_flag_with_keyspace(self):
        message = PrepareMessage("a", keyspace='ks')
        io = Mock()

        for version in ProtocolVersion.SUPPORTED_VERSIONS:
            if ProtocolVersion.uses_keyspace_flag(version):
                message.send_body(io, version)
                self._check_calls(io, [
                    (b'\x00\x00\x00\x01',),
                    (b'a',),
                    (b'\x00\x00\x00\x01',),
                    (b'\x00\x02',),
                    (b'ks',),
                ])
            else:
                with pytest.raises(UnsupportedOperation):
                    message.send_body(io, version)
            io.reset_mock()

    def test_keyspace_flag_raises_before_v5(self):
        keyspace_message = QueryMessage('a', consistency_level=3, keyspace='ks')
        io = Mock(name='io')

        with pytest.raises(UnsupportedOperation, match='Keyspaces.*set'):
            keyspace_message.send_body(io, protocol_version=4)
        io.assert_not_called()

    def test_keyspace_written_with_length(self):
        io = Mock(name='io')
        base_expected = [
            (b'\x00\x00\x00\x01',),
            (b'a',),
            (b'\x00\x03',),
            (b'\x00\x00\x00\x80',),  # options w/ keyspace flag
        ]

        QueryMessage('a', consistency_level=3, keyspace='ks').send_body(
            io, protocol_version=5
        )
        self._check_calls(io, base_expected + [
            (b'\x00\x02',),  # length of keyspace string
            (b'ks',),
        ])

        io.reset_mock()

        QueryMessage('a', consistency_level=3, keyspace='keyspace').send_body(
            io, protocol_version=5
        )
        self._check_calls(io, base_expected + [
            (b'\x00\x08',),  # length of keyspace string
            (b'keyspace',),
        ])

    def test_batch_message_with_keyspace(self):
        self.maxDiff = None
        buf = io.BytesIO()
        batch = BatchMessage(
            batch_type=BatchType.LOGGED,
            queries=((False, 'stmt a', (b'param a',)),
                     (False, 'stmt b', (b'param b',)),
                     (False, 'stmt c', (b'param c',))
                     ),
            consistency_level=3,
            keyspace='ks'
        )
        batch.send_body(buf, protocol_version=5)
        expected = (
            b'\x00'              # batch type LOGGED
            b'\x00\x03'         # 3 queries
            b'\x00'              # not prepared
            b'\x00\x00\x00\x06' b'stmt a'  # longstring 'stmt a'
            b'\x00\x01'         # 1 param
            b'\x00\x00\x00\x07' b'param a'  # write_value 'param a'
            b'\x00'              # not prepared
            b'\x00\x00\x00\x06' b'stmt b'
            b'\x00\x01'
            b'\x00\x00\x00\x07' b'param b'
            b'\x00'
            b'\x00\x00\x00\x06' b'stmt c'
            b'\x00\x01'
            b'\x00\x00\x00\x07' b'param c'
            b'\x00\x03'         # consistency level
            b'\x00\x00\x00\x80'  # flags (keyspace)
            b'\x00\x02' b'ks'   # keyspace
        )
        self.assertEqual(buf.getvalue(), expected)


class ProtocolFeaturesPlumbingTest(unittest.TestCase):
    """
    The negotiated ProtocolFeatures must flow from encode_message into each
    message's send_body, so serialization can emit fields belonging to
    protocol extensions exactly on the connections that negotiated them.
    """

    class CapturingMessage(_MessageType):
        opcode = 0x00
        name = 'CAPTURE'

        def __init__(self):
            self.seen_features = []

        def send_body(self, f, protocol_version, protocol_features=None):
            self.seen_features.append(protocol_features)

    def test_encode_message_forwards_protocol_features_to_send_body(self):
        features = ProtocolFeatures()
        msg = self.CapturingMessage()
        ProtocolHandler.encode_message(msg, stream_id=0, protocol_version=4, compressor=None,
                                       allow_beta_protocol_version=False, protocol_features=features)
        assert msg.seen_features == [features]
        assert msg.seen_features[0] is features

    def test_encode_message_forwards_protocol_features_when_compressing(self):
        features = ProtocolFeatures()
        msg = self.CapturingMessage()
        ProtocolHandler.encode_message(msg, stream_id=0, protocol_version=4, compressor=lambda body: body,
                                       allow_beta_protocol_version=False, protocol_features=features)
        assert msg.seen_features[0] is features

    def test_encode_message_fails_without_protocol_features(self):
        msg = self.CapturingMessage()

        with pytest.raises(TypeError, match='positional argument'):
            ProtocolHandler.encode_message(msg, stream_id=0, protocol_version=4, compressor=None,
                                       allow_beta_protocol_version=False)


class FrameByteIdentityTest(unittest.TestCase):
    """
    Threading ProtocolFeatures into serialization is pure plumbing: with no
    extension consuming it (and for all-default features), every frame must be
    byte-identical to what the driver produced before the parameter existed.
    The expected frames below were captured from the pre-change encoder.
    """

    EXPECTED_FRAMES: ClassVar[dict] = {
        'startup_v4': '0400000701000000160001000b43514c5f56455253494f4e0005332e342e35',
        'options_v4': '040000070500000000',
        'register_v4': '040000070b000000220002000f544f504f4c4f47595f4348414e4745000d5354415455535f4348414e4745',
        'auth_response_v4': '040000070f0000000e0000000a00757365720070617373',
        'prepare_v4': '0400000709000000220000001e53454c454354202a2046524f4d206b732e74205748455245206b203d203f',
        'prepare_v5_keyspace': '0500000709000000270000001b53454c454354202a2046524f4d2074205748455245206b203d203f0000000100026b73',
        'query_v3': '0300000707000000270000001253454c454354202a2046524f4d206b732e74000434000013880008000462d53c8abac0',
        'execute_v3': '030000070a00000033000412345678000a2d000200000002000100000003616263000000640000000b504147494e475354415445000000003ade68b1',
        'batch_v3': '030000070d00000043000002000000001f494e5345525420494e544f206b732e7420286b292056414c5545532028312900000100041234567800010000000200020001200000000006a11e3d',
        'query_v4': '0400000707000000270000001253454c454354202a2046524f4d206b732e74000434000013880008000462d53c8abac0',
        'execute_v4': '040000070a00000033000412345678000a2d000200000002000100000003616263000000640000000b504147494e475354415445000000003ade68b1',
        'batch_v4': '040000070d00000043000002000000001f494e5345525420494e544f206b732e7420286b292056414c5545532028312900000100041234567800010000000200020001200000000006a11e3d',
        'query_v5': '05000007070000002a0000001253454c454354202a2046524f4d206b732e74000400000034000013880008000462d53c8abac0',
        'execute_v5': '050000070a0000003c0004123456780004aabbccdd000a0000002d000200000002000100000003616263000000640000000b504147494e475354415445000000003ade68b1',
        'batch_v5': '050000070d00000046000002000000001f494e5345525420494e544f206b732e7420286b292056414c5545532028312900000100041234567800010000000200020001000000200000000006a11e3d',
    }

    @staticmethod
    def _make_cases():
        cases = [
            ('startup_v4', StartupMessage(cqlversion="3.4.5", options={}), 4),
            ('options_v4', OptionsMessage(), 4),
            ('register_v4', RegisterMessage(["TOPOLOGY_CHANGE", "STATUS_CHANGE"]), 4),
            ('auth_response_v4', AuthResponseMessage(b"\x00user\x00pass"), 4),
            ('prepare_v4', PrepareMessage("SELECT * FROM ks.t WHERE k = ?"), 4),
            ('prepare_v5_keyspace', PrepareMessage("SELECT * FROM t WHERE k = ?", keyspace="ks"), 5),
        ]
        for pv in (3, 4, 5):
            cases.append((
                'query_v%d' % pv,
                QueryMessage("SELECT * FROM ks.t", ConsistencyLevel.QUORUM,
                             serial_consistency_level=ConsistencyLevel.SERIAL,
                             fetch_size=5000, timestamp=1234567890123456),
                pv,
            ))
            cases.append((
                'execute_v%d' % pv,
                ExecuteMessage(b"\x12\x34\x56\x78", [b"\x00\x01", b"abc"],
                               ConsistencyLevel.LOCAL_ONE, fetch_size=100,
                               paging_state=b"PAGINGSTATE",
                               result_metadata_id=b"\xaa\xbb\xcc\xdd" if pv >= 5 else None,
                               timestamp=987654321),
                pv,
            ))
            cases.append((
                'batch_v%d' % pv,
                BatchMessage(BatchType.LOGGED,
                             [(False, "INSERT INTO ks.t (k) VALUES (1)", []),
                              (True, b"\x12\x34\x56\x78", [b"\x00\x02"])],
                             ConsistencyLevel.ONE, timestamp=111222333),
                pv,
            ))
        return cases

    def _assert_frames(self, protocol_features):
        for name, msg, pv in self._make_cases():
            frame = ProtocolHandler.encode_message(
                msg, stream_id=7, protocol_version=pv, compressor=None,
                allow_beta_protocol_version=False, protocol_features=protocol_features)
            assert frame.hex() == self.EXPECTED_FRAMES[name], name

    def test_frames_without_features(self):
        self._assert_frames(None)

    def test_frames_with_default_features(self):
        self._assert_frames(ProtocolFeatures())


class _WriteCountingStream(object):
    """A BytesIO proxy that records every f.write() call.

    Used to assert how many write calls _QueryMessage._write_query_params()
    makes and how the param bytes are split across them.
    """

    def __init__(self):
        self._buf = io.BytesIO()
        self.writes = []

    def write(self, data):
        self.writes.append(bytes(data))
        return self._buf.write(data)

    def getvalue(self):
        return self._buf.getvalue()


class WriteQueryParamsBufferAccumulationTest(unittest.TestCase):
    """
    Tests for the buffer accumulation optimization in
    _QueryMessage._write_query_params().

    The optimization replaces per-parameter write_value(f, param) calls with
    list.append + b"".join + single f.write().  These tests verify both the
    serialized bytes and the number of f.write() calls: the bytes are
    identical to the original write_value() behaviour, small params are
    emitted in as few writes as possible, large params are written directly,
    and the transient buffer is flushed before it can grow unboundedly.
    """

    # -- helpers ----------------------------------------------------------

    @staticmethod
    def _reference_write_value_bytes(params):
        """Build expected bytes using the original write_value() function."""
        buf = io.BytesIO()
        buf.write(uint16_pack(len(params)))
        for p in params:
            write_value(buf, p)
        return buf.getvalue()

    @classmethod
    def _expected_execute_body(cls, query_id, consistency_level, params,
                               protocol_version=4):
        """Build the full expected body of a minimal ExecuteMessage."""
        buf = io.BytesIO()
        # ExecuteMessage.send_body() writes the query_id as a [string]
        write_string(buf, query_id)
        # v5+ EXECUTE carries a result-metadata-id; empty without a cached id
        if ProtocolVersion.uses_prepared_metadata(protocol_version):
            write_string(buf, b'')
        write_consistency_level(buf, consistency_level)
        # minimal message: no flags besides _VALUES_FLAG, written as a single
        # byte on protocol versions 3 and 4 and as a 4-byte uint on v5+
        if ProtocolVersion.uses_int_query_flags(protocol_version):
            write_uint(buf, _VALUES_FLAG)
        else:
            write_byte(buf, _VALUES_FLAG)
        buf.write(cls._reference_write_value_bytes(params))
        return buf.getvalue()

    @staticmethod
    def _execute_msg_bytes(msg, protocol_version):
        """Serialize an ExecuteMessage and return the raw bytes."""
        buf = io.BytesIO()
        msg.send_body(buf, protocol_version)
        return buf.getvalue()

    # -- basic write_value parity -----------------------------------------

    def test_normal_params(self):
        """Normal (non-NULL, non-UNSET) byte-string parameters."""
        params = [b'hello', b'world', b'\x00\x01\x02']
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_null_params(self):
        """NULL parameters must serialize as int32(-1)."""
        params = [None, None]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_unset_params(self):
        """UNSET parameters must serialize as int32(-2)."""
        params = [_UNSET_VALUE, _UNSET_VALUE]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=4)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 4, params)
        self.assertEqual(expected, raw)

    def test_mixed_params(self):
        """Mix of normal, NULL and UNSET params in one message."""
        params = [b'data', None, _UNSET_VALUE, b'more', None]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_empty_bytes_param(self):
        """An empty bytes value (length 0) must differ from NULL (length -1)."""
        params = [b'']
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)
        # Verify it's NOT serialized as NULL: the actual (raw) body carries a
        # zero length prefix followed by zero value bytes, never int32(-1)
        self.assertNotIn(int32_pack(-1), raw)

    def test_empty_query_params_list(self):
        """An empty params list should write count=0 and nothing else."""
        params = []
        expected_params = self._reference_write_value_bytes(params)
        self.assertEqual(expected_params, uint16_pack(0))
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_none_query_params(self):
        """When query_params is None, no param block or _VALUES_FLAG is written."""
        msg1 = ExecuteMessage(query_id=b'qid', query_params=None,
                              consistency_level=1)
        raw1 = self._execute_msg_bytes(msg1, protocol_version=4)
        expected1 = io.BytesIO()
        write_string(expected1, b'qid')
        write_consistency_level(expected1, 1)
        write_byte(expected1, 0)  # flags: no _VALUES_FLAG, no param block follows
        self.assertEqual(expected1.getvalue(), raw1)

    def test_large_vector_param(self):
        """Large parameter simulating a high-dimensional vector embedding."""
        # 768-dimensional float32 vector = 3072 bytes
        vector_bytes = struct.pack('768f', *([0.123456] * 768))
        params = [vector_bytes]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_params_cross_direct_threshold(self):
        """Mixed small and large (direct-written) params must serialize exactly."""
        params = [b'\xab' * 30000, None, _UNSET_VALUE, b'\xcd' * 30000, b'x'] * 4
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_query_message_with_params(self):
        """QueryMessage (not just ExecuteMessage) uses the same code path."""
        params = [b'val1', None, b'val2']
        msg = QueryMessage(query='SELECT * FROM t WHERE k=? AND v=? AND w=?',
                           consistency_level=1,
                           query_params=params)
        raw = io.BytesIO()
        msg.send_body(raw, protocol_version=4)
        expected = io.BytesIO()
        write_longstring(expected, msg.query)
        # _write_query_params writes consistency level, then the flags byte,
        # then the param section
        write_consistency_level(expected, 1)
        write_byte(expected, _VALUES_FLAG)
        expected.write(self._reference_write_value_bytes(params))
        self.assertEqual(expected.getvalue(), raw.getvalue())

    def test_proto_v3_vs_v4_params(self):
        """The param encoding should be identical across protocol versions."""
        params = [b'abc', None, b'xyz']
        msg_v3 = ExecuteMessage(query_id=b'qid', query_params=params,
                                consistency_level=1)
        msg_v4 = ExecuteMessage(query_id=b'qid', query_params=params,
                                consistency_level=1)
        raw_v3 = self._execute_msg_bytes(msg_v3, protocol_version=3)
        raw_v4 = self._execute_msg_bytes(msg_v4, protocol_version=4)
        expected_v3 = self._expected_execute_body(b'qid', 1, params,
                                                  protocol_version=3)
        expected_v4 = self._expected_execute_body(b'qid', 1, params,
                                                  protocol_version=4)
        self.assertEqual(expected_v3, raw_v3)
        self.assertEqual(expected_v4, raw_v4)

    def test_proto_v5_params(self):
        """On v5 the query flags are a 4-byte uint, then the same param bytes."""
        params = [b'abc', None, b'xyz']
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=5)
        expected = self._expected_execute_body(b'qid', 1, params,
                                               protocol_version=5)
        self.assertEqual(expected, raw)
        # v5: query_id(5) + metadata-id sentinel(2) + consistency(2), then
        # the 4-byte uint flags prefix
        self.assertEqual(uint32_pack(_VALUES_FLAG), raw[9:13])
        self.assertEqual(self._reference_write_value_bytes(params), raw[13:])

    def test_encode_message_roundtrip(self):
        """Full encode_message path exercises header + body framing."""
        params = [b'roundtrip']
        msg = QueryMessage(query='SELECT 1',
                           consistency_level=1,
                           query_params=params)
        # encode_message returns the full on-wire frame
        frame = ProtocolHandler.encode_message(msg, stream_id=1,
                                               protocol_version=4,
                                               compressor=None,
                                               allow_beta_protocol_version=False,
                                               protocol_features=None)
        # both the pure-Python and Cython handlers return plain bytes
        # (BytesIO.getvalue())
        self.assertEqual(bytes, type(frame))
        # 9-byte header as ProtocolHandler._write_header writes it, then body
        body = io.BytesIO()
        write_longstring(body, msg.query)
        write_consistency_level(body, 1)
        write_byte(body, _VALUES_FLAG)
        body.write(self._reference_write_value_bytes(params))
        expected_frame = (v3_header_pack(4, 0, 1, msg.opcode)
                          + int32_pack(len(body.getvalue()))
                          + body.getvalue())
        self.assertEqual(expected_frame, frame)

    def test_many_params(self):
        """50 parameters to exercise the accumulation loop at scale."""
        params = [b'param_%03d' % i for i in range(50)]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_single_null_param(self):
        """Regression: a single NULL param should serialize correctly."""
        params = [None]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, raw)

    def test_single_unset_param(self):
        """Regression: a single UNSET param should serialize correctly."""
        params = [_UNSET_VALUE]
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=4)
        raw = self._execute_msg_bytes(msg, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 4, params)
        self.assertEqual(expected, raw)

    # -- write-count behaviour --------------------------------------------

    def test_all_small_params_single_write(self):
        """All-small params: the whole param section is written in one call."""
        params = [b'a' * 255, b'b' * 255, b'c' * 10, None, _UNSET_VALUE]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # query_id (2 writes), consistency, flags, then one joined param write
        self.assertEqual(5, len(f.writes))
        self.assertEqual(self._reference_write_value_bytes(params),
                         f.writes[-1])

    def test_253_params_single_param_section_write(self):
        """253 params (the fast-path bound) still emit the whole param
        section in exactly one write.

        With 253 params the accumulated buffer peaks at
        2 + 259 * 253 = 65529 bytes (the 2-byte count prefix plus at most
        259 bytes per param: a 255-byte payload and its int32 length
        prefix), below the 64KiB flush threshold, so the flush check can
        never fire and the fast path skips it entirely."""
        params = [b'a' * 255 for _ in range(253)]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # two writes for the query_id string, one for the consistency level,
        # one for the flags byte, and one write for the whole param section
        self.assertEqual(5, len(f.writes))
        self.assertEqual(self._reference_write_value_bytes(params),
                         f.writes[-1])

    def test_254_params_boundary_still_single_write(self):
        """254 params take the flush-accounting path, but the flush fires
        exactly at the final param (2 + 259 * 254 = 65788 >= 64KiB) and
        replaces the final join write, so the section is still one write."""
        params = [b'a' * 255 for _ in range(254)]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        self.assertEqual(5, len(f.writes))
        self.assertEqual(self._reference_write_value_bytes(params),
                         f.writes[-1])

    def test_255_params_flush_mid_section(self):
        """255 params force a mid-loop flush: the section is split across
        two writes (>1), unlike the single-join fast path."""
        params = [b'a' * 255 for _ in range(255)]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # query_id (2), consistency, flags, then the flush after param 254
        # and the final join
        self.assertEqual(6, len(f.writes))
        for chunk in f.writes[4:]:
            # a flush chunk holds at most one param beyond the flush
            # threshold (its int32 length prefix + 255-byte payload)
            self.assertLessEqual(
                len(chunk),
                _WRITE_QUERY_PARAMS_FLUSH_THRESHOLD
                + 4 + _WRITE_QUERY_PARAMS_DIRECT_THRESHOLD - 1)

    def test_small_n_fast_path_skips_flush_accounting(self):
        """The <=253-param fast path must ignore the flush threshold
        entirely: with the threshold patched down to a tiny value, 253
        params still emit one write, while 254 params (accounting path)
        flush mid-loop."""
        params = [b'a' * 255 for _ in range(253)]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        with patch('cassandra.protocol._WRITE_QUERY_PARAMS_FLUSH_THRESHOLD',
                   16):
            msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        self.assertEqual(5, len(f.writes))
        self.assertEqual(self._reference_write_value_bytes(params),
                         f.writes[-1])

        params = [b'a' * 255 for _ in range(254)]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        with patch('cassandra.protocol._WRITE_QUERY_PARAMS_FLUSH_THRESHOLD',
                   16):
            msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # the accounting path honors the threshold: the section is written
        # in several flush chunks
        self.assertGreater(len(f.writes[4:]), 1)

    def test_large_param_written_directly(self):
        """A param >= the direct threshold (256 bytes) is written directly."""
        # Literals, not the constant: derived inputs survived mutation testing
        # for any threshold value; 256 here and 255 below pin it.
        big = b'y' * 256
        params = [b'x', None, big]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # query_id (2), consistency level (1), flags byte (1), joined prefix
        # buffer (1), then the large value written directly (1)
        self.assertEqual(6, len(f.writes))
        self.assertEqual(big, f.writes[-1])
        # the large value is not part of the joined prefix buffer write
        self.assertNotIn(big, f.writes[4])

    def test_param_below_direct_threshold_stays_buffered(self):
        """A 255-byte param (one below the direct threshold) is joined into
        the single param-section write, not written directly."""
        small = b'a' * 255
        params = [b'x', None, small]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # query_id (2), consistency, flags, one joined param write (255 B in it)
        self.assertEqual(5, len(f.writes))
        self.assertEqual(self._reference_write_value_bytes(params),
                         f.writes[-1])

    def test_flush_threshold_bounds_transient_buffer(self):
        """2000 x 255-byte params force mid-loop flushes at the 64KB cap."""
        params = [b'a' * 255 for _ in range(2000)]
        f = _WriteCountingStream()
        msg = ExecuteMessage(query_id=b'qid', query_params=params,
                             consistency_level=1)
        msg.send_body(f, protocol_version=4)
        expected = self._expected_execute_body(b'qid', 1, params)
        self.assertEqual(expected, f.getvalue())
        # without the flush cap this ~518KB section would be one write;
        # writes[4:] skips query_id (2), consistency and flags
        param_writes = f.writes[4:]
        self.assertGreater(len(param_writes), 1)
        for chunk in param_writes:
            # a flush chunk holds at most one param beyond the flush
            # threshold (its int32 length prefix + 255-byte payload)
            self.assertLessEqual(
                len(chunk),
                _WRITE_QUERY_PARAMS_FLUSH_THRESHOLD
                + 4 + _WRITE_QUERY_PARAMS_DIRECT_THRESHOLD - 1)

    # -- BatchMessage buffer accumulation tests ---------------------------

    @staticmethod
    def _batch_msg_bytes(queries, protocol_version=4, **kwargs):
        """Serialize a BatchMessage and return the raw bytes."""
        msg = BatchMessage(batch_type=BatchType.LOGGED, queries=queries,
                           consistency_level=1, **kwargs)
        buf = io.BytesIO()
        msg.send_body(buf, protocol_version)
        return buf.getvalue()

    def test_batch_prepared_queries_with_params(self):
        """Batch of prepared queries with byte params serializes correctly."""
        queries = [
            (True, b'\x01\x02\x03\x04', [b'val1', b'val2']),
            (True, b'\x01\x02\x03\x04', [b'val3', None]),
        ]
        raw = self._batch_msg_bytes(queries)
        self.assertIn(b'val1', raw)
        self.assertIn(b'val2', raw)
        self.assertIn(b'val3', raw)
        self.assertIn(int32_pack(-1), raw)  # NULL

    def test_batch_unprepared_queries(self):
        """Batch of unprepared (string) queries serializes correctly."""
        queries = [
            (False, 'INSERT INTO t (k) VALUES (?)', [b'\x01']),
            (False, 'INSERT INTO t (k) VALUES (?)', [b'\x02']),
        ]
        raw = self._batch_msg_bytes(queries)
        self.assertIn(b'INSERT INTO t (k) VALUES (?)', raw)

    def test_batch_mixed_prepared_unprepared(self):
        """Batch mixing prepared and unprepared queries."""
        queries = [
            (False, 'SELECT 1', []),
            (True, b'\xab\xcd', [b'data']),
        ]
        raw = self._batch_msg_bytes(queries)
        self.assertIn(b'SELECT 1', raw)
        self.assertIn(b'data', raw)

    def test_batch_empty_queries(self):
        """Batch with zero queries."""
        raw = self._batch_msg_bytes([])
        self.assertIn(uint16_pack(0), raw)

    def test_batch_many_queries(self):
        """Batch with 50 queries to exercise accumulation at scale."""
        queries = [
            (True, b'\x01\x02', [b'param_%03d' % i])
            for i in range(50)
        ]
        raw = self._batch_msg_bytes(queries)
        self.assertIn(uint16_pack(50), raw)
        for i in range(50):
            self.assertIn(b'param_%03d' % i, raw)

    def test_batch_null_and_unset_params(self):
        """Batch params with NULL and UNSET values."""
        queries = [
            (True, b'\x01', [None, _UNSET_VALUE, b'ok']),
        ]
        raw = self._batch_msg_bytes(queries, protocol_version=4)
        self.assertIn(int32_pack(-1), raw)   # NULL
        self.assertIn(int32_pack(-2), raw)   # UNSET
        self.assertIn(b'ok', raw)

    def test_batch_vector_params(self):
        """Batch with large vector params (simulating bulk vector INSERT)."""
        vector = struct.pack('128f', *([0.5] * 128))
        queries = [
            (True, b'\x01\x02', [int32_pack(i), vector])
            for i in range(10)
        ]
        raw = self._batch_msg_bytes(queries)
        # 10 copies of the vector should appear
        count = 0
        start = 0
        while True:
            idx = raw.find(vector, start)
            if idx == -1:
                break
            count += 1
            start = idx + 1
        self.assertEqual(count, 10)

    def test_batch_send_body_single_write_call_prepared_params(self):
        """Prepared-statement params must emit exactly one f.write() call."""
        queries = [(True, b'\x01\x02', [b'val1', None, _UNSET_VALUE])]
        msg = BatchMessage(batch_type=BatchType.LOGGED, queries=queries,
                           consistency_level=1)
        w = _WriteCountingStream()
        msg.send_body(w, protocol_version=4)
        self.assertEqual(len(w.writes), 1)

    def test_batch_send_body_single_write_call_unprepared_params(self):
        """Unprepared (string query) params must emit exactly one f.write() call."""
        queries = [
            (False, 'SELECT 1', [b'a', b'b']),
            (False, 'SELECT 2', [None]),
        ]
        msg = BatchMessage(batch_type=BatchType.LOGGED, queries=queries,
                           consistency_level=1)
        w = _WriteCountingStream()
        msg.send_body(w, protocol_version=4)
        self.assertEqual(len(w.writes), 1)

    def test_batch_send_body_single_write_call_with_trailer_fields(self):
        """Optional trailer fields (serial CL, timestamp, keyspace): one write()."""
        queries = [
            (True, b'\x01\x02', [b'val1', None]),
            (False, 'SELECT 1', [_UNSET_VALUE]),
        ]
        msg = BatchMessage(batch_type=BatchType.LOGGED, queries=queries,
                           consistency_level=1, serial_consistency_level=8,
                           timestamp=12345, keyspace='ks')
        w = _WriteCountingStream()
        msg.send_body(w, protocol_version=5)
        self.assertEqual(len(w.writes), 1)

    def test_batch_send_body_matches_reference_bytes(self):
        """Accumulated send_body output must equal the wire format, byte for byte."""
        queries = [
            (True, b'\x01\x02\x03\x04', [b'val1', None]),
            (False, 'INSERT INTO t (k) VALUES (?)', [b'\x02', _UNSET_VALUE]),
            (True, b'\xaa\xbb\xcc\xdd', [b'']),
        ]
        msg = BatchMessage(batch_type=BatchType.LOGGED, queries=queries,
                           consistency_level=1, serial_consistency_level=8,
                           timestamp=12345, keyspace='ks')
        buf = io.BytesIO()
        msg.send_body(buf, protocol_version=5)

        expected = struct.pack('>B', BatchType.LOGGED.value) + struct.pack('>H', len(queries))
        # query 1: prepared, one value and one NULL param
        expected += struct.pack('>B', 1) + struct.pack('>H', len(queries[0][1])) + queries[0][1]
        expected += struct.pack('>H', 2)
        expected += struct.pack('>i', len(b'val1')) + b'val1'
        expected += struct.pack('>i', -1)
        # query 2: unprepared, one value and one UNSET param
        stmt = queries[1][1].encode('utf8')
        expected += struct.pack('>B', 0) + struct.pack('>i', len(stmt)) + stmt
        expected += struct.pack('>H', 2)
        expected += struct.pack('>i', 1) + b'\x02'
        expected += struct.pack('>i', -2)
        # query 3: prepared, one empty-bytes param
        expected += struct.pack('>B', 1) + struct.pack('>H', len(queries[2][1])) + queries[2][1]
        expected += struct.pack('>H', 1) + struct.pack('>i', 0)
        # consistency level, int flags (protocol v5), serial consistency, timestamp, keyspace
        expected += struct.pack('>H', 1)
        expected += struct.pack('>i', 0x10 | 0x20 | 0x80)
        expected += struct.pack('>H', 8)
        expected += struct.pack('>q', 12345)
        ks = b'ks'
        expected += struct.pack('>H', len(ks)) + ks

        self.assertEqual(buf.getvalue(), expected)

    @staticmethod
    def _legacy_batch_send_body(msg, f, protocol_version, protocol_features=None):
        """Pre-optimization BatchMessage.send_body (per-field writes)."""
        write_byte(f, msg.batch_type.value)
        write_short(f, len(msg.queries))
        for prepared, string_or_query_id, params in msg.queries:
            if not prepared:
                write_byte(f, 0)
                write_longstring(f, string_or_query_id)
            else:
                write_byte(f, 1)
                write_short(f, len(string_or_query_id))
                f.write(string_or_query_id)
            write_short(f, len(params))
            for param in params:
                write_value(f, param)
        write_consistency_level(f, msg.consistency_level)
        flags = 0
        if msg.serial_consistency_level:
            flags |= _WITH_SERIAL_CONSISTENCY_FLAG
        if msg.timestamp is not None:
            flags |= _PROTOCOL_TIMESTAMP_FLAG
        if msg.keyspace:
            flags |= _WITH_KEYSPACE_FLAG
        if ProtocolVersion.uses_int_query_flags(protocol_version):
            write_int(f, flags)
        else:
            write_byte(f, flags)
        if msg.serial_consistency_level:
            write_consistency_level(f, msg.serial_consistency_level)
        if msg.timestamp is not None:
            write_long(f, msg.timestamp)
        if (ProtocolVersion.uses_keyspace_flag(protocol_version)
                and msg.keyspace is not None):
            write_string(f, msg.keyspace)
        if protocol_features is not None and protocol_features.tablets_routing_v2:
            write_short(f, msg.routing_statement_index)
            write_byte(f, msg.tablet_version_block or 0)

    def test_batch_send_body_matches_legacy_across_matrix(self):
        """Byte-identical to the per-field writes; small bodies use one write()."""
        query_sets = [
            [],
            [(False, 'SELECT 1', [])],
            [(True, b'\x01\x02', [b'a', None, _UNSET_VALUE, b''])],
            [(False, 'INSERT INTO t (k) VALUES (?)', [b'\x01']),
             (True, b'\xaa\xbb', [b'x' * 300, None])],
            [(False, 'INSERT INTO t (k) VALUES (\u00e9\u4e2d\U0001f600)',
              ['\u00e9\u4e2d\U0001f600'.encode('utf8')])],
            [(False, 'SELECT \u00e9', [])],
        ]
        trailers = [
            {},
            {'serial_consistency_level': 8},
            {'timestamp': 12345},
            {'timestamp': 0},
            {'serial_consistency_level': 9, 'timestamp': 7, 'keyspace': 'ks'},
            {'keyspace': 'ks'},
            {'routing_statement_index': 0, 'tablet_version_block': 3},
        ]
        v2 = ProtocolFeatures(tablets_routing_v2=True)
        for pv, queries, kw, pf in itertools.product(
                (3, 4, 5, 6), query_sets, trailers, (None, v2)):
            msg = BatchMessage(BatchType.UNLOGGED, queries, 1, **kw)
            ctx = (pv, queries, kw, pf)
            if kw.get('keyspace') and not ProtocolVersion.uses_keyspace_flag(pv):
                with self.assertRaises(UnsupportedOperation):
                    msg.send_body(io.BytesIO(), pv, pf)
                continue
            old, new, w = io.BytesIO(), io.BytesIO(), _WriteCountingStream()
            self._legacy_batch_send_body(msg, old, pv, pf)
            msg.send_body(new, pv, pf)
            msg.send_body(w, pv, pf)
            self.assertEqual(new.getvalue(), old.getvalue(), ctx)
            if not any(len(p) >= _WRITE_QUERY_PARAMS_DIRECT_THRESHOLD
                       for _, _, ps in queries for p in ps
                       if isinstance(p, bytes)):
                self.assertEqual(len(w.writes), 1, ctx)

    def test_batch_large_unprepared_query_written_directly(self):
        """A large unprepared query string bypasses the join buffer."""
        stmt = 'SELECT * FROM t WHERE k IN (%s)' % ','.join(['1'] * 200)
        msg = BatchMessage(BatchType.LOGGED, [(False, stmt, [b'a'])], 1)
        w = _WriteCountingStream()
        msg.send_body(w, 4)
        self.assertEqual(w.writes[1], stmt.encode('utf8'))
        self.assertEqual(len(w.writes), 3)
        old = io.BytesIO()
        self._legacy_batch_send_body(msg, old, 4)
        self.assertEqual(w.getvalue(), old.getvalue())

    def test_batch_flush_bounds_every_write(self):
        """No write exceeds the flush threshold by more than one small item."""
        small = b'p' * (_WRITE_QUERY_PARAMS_DIRECT_THRESHOLD - 1)
        cases = {
            'small params': [(True, b'\x01', [small] * 100)] * 10,
            'null params': [(True, b'\x01' * 16, [None] * 20)] * 3000,
            'unset params': [(True, b'\x01', [_UNSET_VALUE] * 20)] * 3000,
            'no params': [(False, 'INSERT INTO t (k) VALUES (1)', [])] * 5000,
        }
        # one statement header or one buffered param may cross the threshold
        limit = (_WRITE_QUERY_PARAMS_FLUSH_THRESHOLD
                 + _WRITE_QUERY_PARAMS_DIRECT_THRESHOLD + 8)
        for name, queries in cases.items():
            msg = BatchMessage(BatchType.LOGGED, queries, 1)
            w = _WriteCountingStream()
            msg.send_body(w, 4)
            self.assertGreater(len(w.writes), 1, name)
            self.assertLessEqual(max(map(len, w.writes)), limit, name)
            old = io.BytesIO()
            self._legacy_batch_send_body(msg, old, 4)
            self.assertEqual(w.getvalue(), old.getvalue(), name)

    def test_batch_multibyte_str_framing(self):
        """Lengths are byte counts, not characters, for str queries/keyspace."""
        stmt, ks = 'SELECT \u00e9\u4e2d\U0001f600', 'k\u00e9'
        msg = BatchMessage(BatchType.LOGGED, [(False, stmt, [])], 1, keyspace=ks)
        buf = io.BytesIO()
        msg.send_body(buf, 5)
        raw = buf.getvalue()
        self.assertIn(int32_pack(len(stmt.encode('utf8'))) + stmt.encode('utf8'), raw)
        ks_bytes = ks.encode('utf8')
        self.assertTrue(raw.endswith(uint16_pack(len(ks_bytes)) + ks_bytes))

    def test_batch_large_param_written_directly_and_bytes_match(self):
        """Large params bypass the join buffer (extra write) without changing bytes."""
        big = b'x' * (_WRITE_QUERY_PARAMS_DIRECT_THRESHOLD * 4)
        msg = BatchMessage(BatchType.LOGGED, [(True, b'\x01', [b'a', big, b'b'])], 1)
        w = _WriteCountingStream()
        msg.send_body(w, 4)
        self.assertEqual(len(w.writes), 3)
        old, new = io.BytesIO(), io.BytesIO()
        self._legacy_batch_send_body(msg, old, 4)
        msg.send_body(new, 4)
        self.assertEqual(new.getvalue(), old.getvalue())
