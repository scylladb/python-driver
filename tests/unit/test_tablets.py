import unittest
from io import BytesIO
from uuid import UUID, uuid4

from cassandra import ConsistencyLevel, ProtocolVersion
from cassandra.protocol import BatchMessage, ExecuteMessage, _NO_ROUTING_STATEMENT
from cassandra.query import BatchType
from cassandra.protocol_features import ProtocolFeatures
from cassandra.tablets import Tablets, Tablet, choose_tablet_version_block, random_tablet_version_block

class TabletsTest(unittest.TestCase):
    def compare_ranges(self, tablets, ranges):
        assert len(tablets) == len(ranges)

        for idx, tablet in enumerate(tablets):
            assert tablet.first_token == ranges[idx][0], "First token is not correct in tablet: {}".format(tablet)
            assert tablet.last_token == ranges[idx][1], "Last token is not correct in tablet: {}".format(tablet)

    def test_add_tablet_to_empty_tablets(self):
        tablets = Tablets({("test_ks", "test_tb"): []})
        
        tablets.add_tablet("test_ks", "test_tb", Tablet(-6917529027641081857, -4611686018427387905, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-6917529027641081857, -4611686018427387905)])

    def test_add_tablet_at_the_beggining(self):
        tablets = Tablets({("test_ks", "test_tb"): [Tablet(-6917529027641081857, -4611686018427387905, None)]})

        tablets.add_tablet("test_ks", "test_tb", Tablet(-8611686018427387905, -7917529027641081857, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-8611686018427387905, -7917529027641081857),
                                           (-6917529027641081857, -4611686018427387905)])

    def test_add_tablet_at_the_end(self):
        tablets = Tablets({("test_ks", "test_tb"): [Tablet(-6917529027641081857, -4611686018427387905, None)]})

        tablets.add_tablet("test_ks", "test_tb", Tablet(-1, 2305843009213693951, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-6917529027641081857, -4611686018427387905),
                                           (-1, 2305843009213693951)])

    def test_add_tablet_in_the_middle(self):
        tablets = Tablets({("test_ks", "test_tb"): [Tablet(-6917529027641081857, -4611686018427387905, None), 
                                                    Tablet(-1, 2305843009213693951, None)]},)
        
        tablets.add_tablet("test_ks", "test_tb", Tablet(-4611686018427387905, -2305843009213693953, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-6917529027641081857, -4611686018427387905),
                                           (-4611686018427387905, -2305843009213693953),
                                           (-1, 2305843009213693951)])

    def test_add_tablet_intersecting(self):
        tablets = Tablets({("test_ks", "test_tb"): [Tablet(-6917529027641081857, -4611686018427387905, None), 
                                                    Tablet(-4611686018427387905, -2305843009213693953, None),
                                                    Tablet(-2305843009213693953, -1, None),
                                                    Tablet(-1, 2305843009213693951, None)]})
        
        tablets.add_tablet("test_ks", "test_tb", Tablet(-3611686018427387905, -6, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-6917529027641081857, -4611686018427387905),
                                           (-3611686018427387905, -6),
                                           (-1, 2305843009213693951)])

    def test_add_tablet_intersecting_with_first(self):
        tablets = Tablets({("test_ks", "test_tb"): [Tablet(-8611686018427387905, -7917529027641081857, None),
                                                    Tablet(-6917529027641081857, -4611686018427387905, None)]})
        
        tablets.add_tablet("test_ks", "test_tb", Tablet(-8011686018427387905, -7987529027641081857, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-8011686018427387905, -7987529027641081857),
                                           (-6917529027641081857, -4611686018427387905)])

    def test_add_tablet_intersecting_with_last(self):
        tablets = Tablets({("test_ks", "test_tb"): [Tablet(-8611686018427387905, -7917529027641081857, None),
                                                    Tablet(-6917529027641081857, -4611686018427387905, None)]})
        
        tablets.add_tablet("test_ks", "test_tb", Tablet(-5011686018427387905, -2987529027641081857, None))
        
        tablets_list = tablets._tablets.get(("test_ks", "test_tb"))[0]

        self.compare_ranges(tablets_list, [(-8611686018427387905, -7917529027641081857),
                                           (-5011686018427387905, -2987529027641081857)])


class GetTabletForKeyTest(unittest.TestCase):
    """Tests for Tablets.get_tablet_for_key."""

    def test_found(self):
        t1 = Tablet(0, 100, [(uuid4(), 0)])
        t2 = Tablet(100, 200, [(uuid4(), 0)])
        t3 = Tablet(200, 300, [(uuid4(), 0)])
        tablets = Tablets({("ks", "tb"): [t1, t2, t3]})

        class Token:
            def __init__(self, v):
                self.value = v

        result = tablets.get_tablet_for_key("ks", "tb", Token(150))
        self.assertIs(result, t2)

    def test_not_found_empty(self):
        tablets = Tablets({})

        class Token:
            def __init__(self, v):
                self.value = v

        self.assertIsNone(tablets.get_tablet_for_key("ks", "tb", Token(50)))

    def test_not_found_outside_range(self):
        t1 = Tablet(100, 200, [(uuid4(), 0)])
        tablets = Tablets({("ks", "tb"): [t1]})

        class Token:
            def __init__(self, v):
                self.value = v

        # Token value 50 is not > first_token (100) of the tablet whose
        # last_token (200) is >= 50, so no match.
        self.assertIsNone(tablets.get_tablet_for_key("ks", "tb", Token(50)))


class _Token:
    def __init__(self, v):
        self.value = v


class TabletsCopyOnWriteTest(unittest.TestCase):
    """Writers must publish a new (tablets, last_tokens) snapshot, never mutate one a lock-free reader may hold (#1086)."""

    def _ranges(self, lst):
        return [(t.first_token, t.last_token) for t in lst]

    def _make(self):
        h1, h2 = uuid4(), uuid4()
        tablets = [Tablet(0, 100, [(h1, 0)]), Tablet(100, 200, [(h2, 0)]),
                   Tablet(200, 300, [(h1, 0)]), Tablet(300, 400, [(h2, 0)])]
        return Tablets({("ks", "tb"): tablets}), h1, h2

    def _assert_consistent(self, entry):
        tablets, last_tokens = entry
        self.assertEqual([t.last_token for t in tablets], last_tokens)

    def _assert_snapshot_unchanged(self, mutate, expected_after):
        tablets, h1, h2 = self._make()
        snapshot = tablets._tablets[("ks", "tb")]
        before = (list(snapshot[0]), list(snapshot[1]))
        mutate(tablets, h1, h2)
        self.assertEqual(snapshot, before)
        self._assert_consistent(tablets._tablets[("ks", "tb")])
        self.assertEqual(self._ranges(tablets._tablets[("ks", "tb")][0]), expected_after)

    def test_add_overlapping_tablet_keeps_snapshot(self):
        self._assert_snapshot_unchanged(
            lambda t, h1, h2: t.add_tablet("ks", "tb", Tablet(50, 350, [(h1, 0)])),
            [(50, 350)])

    def test_add_non_overlapping_tablet_keeps_snapshot(self):
        self._assert_snapshot_unchanged(
            lambda t, h1, h2: t.add_tablet("ks", "tb", Tablet(400, 500, [(h1, 0)])),
            [(0, 100), (100, 200), (200, 300), (300, 400), (400, 500)])

    def test_drop_tablets_by_host_id_keeps_snapshot(self):
        self._assert_snapshot_unchanged(
            lambda t, h1, h2: t.drop_tablets_by_host_id(h1),
            [(100, 200), (300, 400)])

    def test_drop_tablets_by_host_id(self):
        tablets, h1, h2 = self._make()
        tablets._tablets[("ks", "other")] = ([Tablet(0, 10, [(h2, 0)])], [10])
        tablets.drop_tablets_by_host_id(h2)
        self.assertEqual(self._ranges(tablets._tablets[("ks", "tb")][0]), [(0, 100), (200, 300)])
        self._assert_consistent(tablets._tablets[("ks", "tb")])
        self.assertNotIn(("ks", "other"), tablets._tablets)
        self.assertIsNone(tablets.get_tablet_for_key("ks", "tb", _Token(150)))
        self.assertEqual(tablets.get_tablet_for_key("ks", "tb", _Token(250)).first_token, 200)

    def _lookup_racing(self, write):
        # The reader takes its snapshot, then reads t.value; the write lands in between.
        tablets, h1, h2 = self._make()
        snapshot = tablets._tablets[("ks", "tb")]
        before = (list(snapshot[0]), list(snapshot[1]))
        last = snapshot[0][3]

        class RacingToken:
            reads = 0

            @property
            def value(self):
                RacingToken.reads += 1
                write(tablets, h1, h2)
                return 350

        self.assertIs(tablets.get_tablet_for_key("ks", "tb", RacingToken()), last)
        self.assertEqual(RacingToken.reads, 1)
        self.assertEqual(snapshot, before)
        self._assert_consistent(tablets._tablets[("ks", "tb")])
        return tablets

    def test_add_tablet_during_lookup(self):
        tablets = self._lookup_racing(
            lambda t, h1, h2: t.add_tablet("ks", "tb", Tablet(-1, 1000, [(h1, 0)])))
        self.assertEqual(self._ranges(tablets._tablets[("ks", "tb")][0]), [(-1, 1000)])

    def test_drop_tablets_by_host_id_during_lookup(self):
        # Drops the tablet the reader is about to pick and shifts every later index.
        tablets = self._lookup_racing(lambda t, h1, h2: t.drop_tablets_by_host_id(h2))
        self.assertEqual(self._ranges(tablets._tablets[("ks", "tb")][0]), [(0, 100), (200, 300)])


class TabletLeaderTest(unittest.TestCase):
    """Tests for Tablet.leader, the leader-first replica ordering V2 provides."""

    def test_leader_is_the_first_replica(self):
        leader = uuid4()
        follower = uuid4()
        tablet = Tablet(first_token=-100, last_token=100,
                        replicas=[(leader, 3), (follower, 7)], tablet_version=1)
        assert tablet.leader == leader

    def test_leader_is_none_without_replicas(self):
        # An accessor that raised here would push the guard onto every caller;
        # the load balancing policy relies on getting None instead.
        assert Tablet(first_token=-100, last_token=100, replicas=[]).leader is None
        assert Tablet(first_token=-100, last_token=100, replicas=None).leader is None

    def test_leader_is_reported_regardless_of_version(self):
        # Tablet.leader answers "which replica is first", nothing more: a
        # versionless (V1-sourced) tablet has no meaningful leader, and deciding
        # that is the caller's job, not this property's.
        leader = uuid4()
        tablet = Tablet(first_token=-100, last_token=100, replicas=[(leader, 0)])
        assert tablet.tablet_version is None
        assert tablet.leader == leader


class TabletVersionBlockTest(unittest.TestCase):
    """Tests for tablet_version_block encoding used by TABLETS_ROUTING_V2."""

    def _server_block_matches(self, version, block):
        """Reimplements the server's locator::compare_tablet_version_block."""
        block_value = block & 0x0F
        block_index = (block & 0xF0) >> 4
        hash_block = (version >> (block_index * 4)) & 0x0F
        return hash_block == block_value

    def test_choose_tablet_version_block_matches_server(self):
        """Every block produced by the driver must match the server's check."""
        version = 0x0123456789ABCDEF
        # The index is chosen randomly; sample enough times to exercise many indices.
        for _ in range(256):
            block = choose_tablet_version_block(version)
            self.assertTrue(self._server_block_matches(version, block),
                f"Block 0x{block:02X} did not match server check for version 0x{version:016X}")

    def test_choose_tablet_version_block_covers_all_indices(self):
        """Over many calls the random index selection should probe every block
        index, so that any server-side version change is eventually detected."""
        version = 0xFFFFFFFFFFFFFFFF  # All nibbles are 0xF
        seen_indices = set()
        # 16 indices; 1000 draws makes a missing index astronomically unlikely.
        for _ in range(1000):
            block = choose_tablet_version_block(version)
            seen_indices.add((block >> 4) & 0xF)
        self.assertEqual(seen_indices, set(range(16)))

    def test_choose_tablet_version_block_matches_server_for_signed_version(self):
        """tablet_version is decoded as a *signed* 64-bit int (LongType), so a
        version with the high bit set is stored negative in the driver while the
        server treats it as unsigned. The block the driver emits must still match
        the server's check computed on the unsigned value (sign-boundary guard)."""
        for unsigned in (0x8000000000000000, 0xDEADBEEFCAFEBABE, 0xFFFFFFFFFFFFFFFF):
            signed = unsigned - (1 << 64)  # how LongType stores a high-bit value
            self.assertLess(signed, 0)
            # Sample enough times to exercise every one of the 16 block indices.
            for _ in range(256):
                block = choose_tablet_version_block(signed)
                self.assertTrue(
                    self._server_block_matches(unsigned, block),
                    f"signed version {signed} (unsigned 0x{unsigned:016X}) produced "
                    f"block 0x{block:02X} that failed the server check")

    def test_random_tablet_version_block_returns_byte(self):
        """Verify random_tablet_version_block returns a value in [0, 255]."""
        for _ in range(100):
            block = random_tablet_version_block()
            self.assertIsInstance(block, int)
            self.assertGreaterEqual(block, 0)
            self.assertLessEqual(block, 255)

    def test_from_row_stores_tablet_version(self):
        """Tablet.from_row stores the tablet_version it is given (the V2 payload field)."""
        version = 0xDEADBEEFCAFEBABE
        tablet = Tablet.from_row(-100, 100, [(uuid4(), 0), (uuid4(), 1)], tablet_version=version)
        self.assertIsNotNone(tablet)
        self.assertEqual(tablet.tablet_version, version)
        self.assertEqual(tablet.first_token, -100)
        self.assertEqual(tablet.last_token, 100)
        self.assertEqual(len(tablet.replicas), 2)


class ExecuteMessageSerializationTest(unittest.TestCase):
    """ExecuteMessage.send_body decides whether to emit the tablet_version_block
    from the serving connection's negotiated protocol features, so the message no
    longer has to be copied per send attempt (TABLETS_ROUTING_V2)."""

    # V4 keeps the encoding minimal: no prepared-metadata id, single-byte flags.
    PROTOCOL_VERSION = ProtocolVersion.V4

    def _make_message(self, tablet_version_block):
        return ExecuteMessage(
            query_id=b"\x01\x02\x03\x04",
            query_params=[],
            consistency_level=ConsistencyLevel.ONE,
            tablet_version_block=tablet_version_block,
        )

    def _encode_body(self, message, protocol_features):
        f = BytesIO()
        message.send_body(f, self.PROTOCOL_VERSION, protocol_features)
        return f.getvalue()

    def test_block_appended_on_v2_connection(self):
        """A V2 connection appends exactly one trailing byte carrying the
        precomputed tablet_version_block."""
        message = self._make_message(0x7A)
        v2 = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        plain = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        self.assertEqual(v2, plain + bytes([0x7A]))

    def test_block_absent_without_v2(self):
        """No trailing byte when the connection did not negotiate V2, and passing
        no features at all is equivalent to V2 being off."""
        message = self._make_message(0x7A)
        no_features = self._encode_body(message, None)
        v2_off = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        self.assertEqual(no_features, v2_off)
        self.assertNotIn(bytes([0x7A]), no_features[-1:])

    def test_missing_block_coalesces_to_zero_on_v2(self):
        """On a V2 connection the server reads exactly one trailing byte per
        EXECUTE, so a message whose block was never computed must still emit a
        zero byte to keep the frame in sync."""
        message = self._make_message(None)
        v2 = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        plain = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        self.assertEqual(v2, plain + bytes([0x00]))

    def test_same_message_encodes_consistently_across_connections(self):
        """The same shared message instance yields the V2 or non-V2 framing purely
        from the features argument, so it is safe to encode concurrently on
        connections with different capabilities without copying it."""
        message = self._make_message(0x3C)
        first = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        second_plain = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        first_again = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        self.assertEqual(first, first_again)
        self.assertEqual(first, second_plain + bytes([0x3C]))


class BatchMessageSerializationTest(unittest.TestCase):
    """BatchMessage.send_body decides whether to emit the routing hint from the
    serving connection's negotiated protocol features (TABLETS_ROUTING_V2)."""

    PROTOCOL_VERSION = ProtocolVersion.V4

    def _make_message(self, **hint):
        queries = [
            (True, b"\x01\x02\x03\x04", [b"\x00\x00\x00\x01"]),
            (False, "INSERT INTO ks.tbl (pk) VALUES (2)", ()),
        ]
        return BatchMessage(BatchType.LOGGED, queries, ConsistencyLevel.ONE, timestamp=42, **hint)

    def _encode_body(self, message, protocol_features):
        f = BytesIO()
        message.send_body(f, self.PROTOCOL_VERSION, protocol_features)
        return f.getvalue()

    def test_hint_appended_on_v2_connection(self):
        """A V2 connection appends the routing statement index as a [short],
        followed by the tablet_version_block byte."""
        message = self._make_message(routing_statement_index=0x0102, tablet_version_block=0xAB)
        v2 = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        plain = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        self.assertEqual(v2, plain + bytes([0x01, 0x02, 0xAB]))

    def test_hint_absent_without_v2(self):
        """No hint when the connection did not negotiate V2, and passing no
        features at all is equivalent to V2 being off."""
        message = self._make_message(routing_statement_index=0, tablet_version_block=0xAB)
        no_features = self._encode_body(message, None)
        v2_off = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        self.assertEqual(no_features, v2_off)
        self.assertEqual(no_features, self._encode_body(self._make_message(), None))

    def test_no_routing_statement_by_default(self):
        """On a V2 connection the server requires a hint on every BATCH, so a
        message built without one names no routing statement, with a zero block."""
        message = self._make_message()
        v2 = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        plain = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        self.assertEqual(_NO_ROUTING_STATEMENT, 0xFFFF)
        self.assertEqual(v2, plain + bytes([0xFF, 0xFF, 0x00]))

    def test_same_message_encodes_consistently_across_connections(self):
        """The same shared message instance yields the V2 or non-V2 framing purely
        from the features argument, so it is safe to encode on connections with
        different capabilities without copying it."""
        message = self._make_message(routing_statement_index=1, tablet_version_block=0x3C)
        first = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        second_plain = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=False))
        first_again = self._encode_body(message, ProtocolFeatures(tablets_routing_v2=True))
        self.assertEqual(first, first_again)
        self.assertEqual(first, second_plain + bytes([0x00, 0x01, 0x3C]))


class TabletFromRowTest(unittest.TestCase):
    """Tests for Tablet.from_row, in particular that emptiness is detected
    correctly regardless of whether `replicas` is a reusable sequence or a
    one-shot iterator/generator."""

    def test_empty_list_returns_none(self):
        self.assertIsNone(Tablet.from_row(0, 100, []))

    def test_empty_generator_returns_none(self):
        # A generator is always truthy, even when empty, so a naive
        # `if not replicas` check would fail to detect this case.
        self.assertIsNone(Tablet.from_row(0, 100, (x for x in [])))

    def test_none_returns_none(self):
        self.assertIsNone(Tablet.from_row(0, 100, None))

    def test_non_empty_list_builds_tablet(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u2 = UUID('87654321-4321-8765-4321-876543218765')
        tablet = Tablet.from_row(0, 100, [(u1, 3), (u2, 7)])
        self.assertIsNotNone(tablet)
        self.assertEqual(tablet.replicas, ((u1, 3), (u2, 7)))
        self.assertTrue(tablet.replica_contains_host_id(u1))
        self.assertEqual(tablet.get_replica_shard_id(u2), 7)


class TabletReplicaDictTest(unittest.TestCase):
    """replica_contains_host_id / get_replica_shard_id lookups."""

    def test_replica_contains_host_id(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u2 = UUID('87654321-4321-8765-4321-876543218765')
        u3 = UUID('aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee')
        t = Tablet(0, 100, [(u1, 3), (u2, 7)])
        self.assertTrue(t.replica_contains_host_id(u1))
        self.assertTrue(t.replica_contains_host_id(u2))
        self.assertFalse(t.replica_contains_host_id(u3))

    def test_replica_contains_host_id_false_when_no_replicas(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        t = Tablet(0, 100, None)
        self.assertFalse(t.replica_contains_host_id(u1))

    def test_get_replica_shard_id(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u2 = UUID('87654321-4321-8765-4321-876543218765')
        u3 = UUID('aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee')
        t = Tablet(0, 100, [(u1, 3), (u2, 7)])
        self.assertEqual(t.get_replica_shard_id(u1), 3)
        self.assertEqual(t.get_replica_shard_id(u2), 7)
        self.assertIsNone(t.get_replica_shard_id(u3))

    def test_host_listed_twice_keeps_first_shard(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u2 = UUID('87654321-4321-8765-4321-876543218765')
        replicas = [(u1, 3), (u2, 7), (u1, 5)]
        for t in (Tablet(0, 100, replicas), Tablet.from_row(0, 100, replicas)):
            self.assertEqual(t.get_replica_shard_id(u1), 3)
            self.assertEqual(t.leader, u1)

    def test_none_host_id_is_not_a_replica(self):
        # A host whose id is still unknown must be treated as a non-replica
        # rather than raising (discovery/metadata transitions).
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        t = Tablet(0, 100, [(u1, 3)])
        self.assertFalse(t.replica_contains_host_id(None))
        self.assertIsNone(t.get_replica_shard_id(None))

    def test_replica_lookup_from_iterator(self):
        """Ensure replica lookups work correctly even when replicas is a
        one-shot iterator (generator), not a reusable list."""
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u2 = UUID('87654321-4321-8765-4321-876543218765')

        def gen():
            yield (u1, 3)
            yield (u2, 7)

        t = Tablet(0, 100, gen())
        self.assertEqual(t.replicas, ((u1, 3), (u2, 7)))
        self.assertEqual(t.get_replica_shard_id(u2), 7)


class TabletHostIdInternTest(unittest.TestCase):
    def test_equal_host_ids_share_one_object(self):
        u = uuid4()
        # UUID(bytes=...) builds a fresh int per object, as wire deserialization does.
        t1 = Tablet(0, 100, [(UUID(bytes=u.bytes), 0)])
        t2 = Tablet.from_row(100, 200, [(UUID(bytes=u.bytes), 1)])
        self.assertIs(t1.leader, t2.leader)
        self.assertEqual(t1.leader, u)
        self.assertIs(next(iter(t1._replica_dict)), next(iter(t2._replica_dict)))


class DropTabletsByHostIdTest(unittest.TestCase):
    """Tests for Tablets.drop_tablets_by_host_id batch-filter path."""

    def test_drop_removes_matching_tablets(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u2 = UUID('87654321-4321-8765-4321-876543218765')
        t1 = Tablet(0, 100, [(u1, 0)])
        t2 = Tablet(100, 200, [(u2, 0)])
        t3 = Tablet(200, 300, [(u1, 1), (u2, 1)])
        tablets = Tablets({("ks", "tb"): [t1, t2, t3]})

        tablets.drop_tablets_by_host_id(u1)

        remaining, last_tokens = tablets._tablets[("ks", "tb")]
        self.assertEqual(len(remaining), 1)
        self.assertIs(remaining[0], t2)
        self.assertEqual(last_tokens, [200])

    def test_drop_none_host_id_is_noop(self):
        t1 = Tablet(0, 100, [(uuid4(), 0)])
        tablets = Tablets({("ks", "tb"): [t1]})
        tablets.drop_tablets_by_host_id(None)
        self.assertEqual(len(tablets._tablets[("ks", "tb")][0]), 1)

    def test_drop_nonexistent_host_id_is_noop(self):
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        u_missing = UUID('aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee')
        t1 = Tablet(0, 100, [(u1, 0)])
        tablets = Tablets({("ks", "tb"): [t1]})
        tablets.drop_tablets_by_host_id(u_missing)
        self.assertEqual(len(tablets._tablets[("ks", "tb")][0]), 1)

    def test_drop_last_tablet_removes_table_keys(self):
        # Dropping the only tablet of a table must not leave an empty entry (PR #651 cleanup).
        u1 = UUID('12345678-1234-5678-1234-567812345678')
        t1 = Tablet(0, 100, [(u1, 0)])
        tablets = Tablets({("ks", "tb"): [t1]})

        tablets.drop_tablets_by_host_id(u1)

        self.assertNotIn(("ks", "tb"), tablets._tablets)
        self.assertFalse(tablets.table_has_tablets("ks", "tb"))
