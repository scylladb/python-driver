from bisect import bisect_left, bisect_right
from random import getrandbits
from threading import Lock
from typing import Optional
from uuid import UUID


def choose_tablet_version_block(tablet_version: int) -> int:
    """
    Encode a tablet_version_block byte from a cached tablet_version.
    Picks a block index at random across calls.
    Returns an int in [0, 255].

    The byte layout: the high nibble is the block index, the low nibble is the value
    of that block. Blocks are indexed from the least significant bits to the most
    significant ones, so block `idx` occupies bits [idx*4, idx*4 + 4).
    """
    # Pick the block index in [0, 15]; getrandbits(4) is a fast C call with no
    # application-level shared state.
    idx = getrandbits(4)
    # Extract the 4-bit nibble at block index `idx` (0 = least significant).
    shift = idx * 4
    nibble = (tablet_version >> shift) & 0xF
    return (idx << 4) | nibble


def random_tablet_version_block() -> int:
    """
    Generate a random tablet_version_block byte for cold start.
    """
    return getrandbits(8)


# host_id.int -> one shared UUID per host; tablets key by its .int so all share one int per host.
# Never pruned: grows with every host ever seen, fine unless hosts churn by thousands.
_host_ids = {}


class Tablet(object):
    """
    Represents a single ScyllaDB tablet.
    It stores information about each replica, its host and shard,
    and the token interval in the format (first_token, last_token].
    """
    __slots__ = ('first_token', 'last_token', 'tablet_version', '_replica_dict')

    def __init__(self, first_token=0, last_token=0, replicas=None, tablet_version=None):
        self.first_token = first_token
        self.last_token = last_token
        # The only replica storage: {host_id.int: shard}, in wire order so the leader is first.
        # Int keys: UUID.__hash__ is pure Python, and the wire's UUID objects can be freed.
        d = {}
        if replicas is not None:
            intern_tbl = _host_ids
            for u, s in replicas:
                key = u.int
                # Key by the canonical UUID's int: each wire UUID carries its own int object.
                canon = intern_tbl.get(key)
                if canon is None:
                    intern_tbl[key] = u
                else:
                    key = canon.int
                # A host listed twice keeps its first shard.
                if key not in d:
                    d[key] = s
        self._replica_dict = d
        # uint64 hash; None = unknown (cold start, or learned over TABLETS_ROUTING_V1).
        self.tablet_version = tablet_version

    def __str__(self):
        return "<Tablet: first_token=%s last_token=%s replicas=%s tablet_version=%s>" \
               % (self.first_token, self.last_token, self.replicas, self.tablet_version)
    __repr__ = __str__

    @staticmethod
    def from_row(first_token, last_token, replicas, tablet_version=None):
        if tablet_version is not None:
            # tablet_version is an unsigned 64-bit value, but it is
            # deserialized from the wire as a signed LongType; normalize it
            # back to unsigned so it matches the server's representation.
            tablet_version &= 0xFFFFFFFFFFFFFFFF
        # Skips __init__ dispatch: runs on every tablets-routing payload. Keep in sync with __init__.
        tablet = Tablet.__new__(Tablet)
        tablet.first_token = first_token
        tablet.last_token = last_token
        # The only replica storage: {host_id.int: shard}, in wire order so the leader is first.
        # Int keys: UUID.__hash__ is pure Python, and the wire's UUID objects can be freed.
        d = {}
        if replicas is not None:
            intern_tbl = _host_ids
            for u, s in replicas:
                key = u.int
                # Key by the canonical UUID's int: each wire UUID carries its own int object.
                canon = intern_tbl.get(key)
                if canon is None:
                    intern_tbl[key] = u
                else:
                    key = canon.int
                # A host listed twice keeps its first shard.
                if key not in d:
                    d[key] = s
        tablet._replica_dict = d
        tablet.tablet_version = tablet_version
        # Consumes replicas once, so empty generators are caught too.
        return tablet if tablet._replica_dict else None

    @property
    def replicas(self):
        # Rebuilt on each access; kept for compatibility. Hot paths read _replica_dict instead.
        return tuple([(_host_ids[k], s) for k, s in self._replica_dict.items()])

    @property
    def leader(self) -> Optional[UUID]:
        """
        The ``host_id`` of this tablet's Raft leader, or ``None`` if there is
        none to report.

        A strongly-consistent tablet has one distinguished replica, the leader,
        that coordinates its writes and its linearizable reads. The server does
        not name it in a separate field: ``TABLETS_ROUTING_V2`` orders the
        replica set so that the leader comes first, which is why this is simply
        ``replicas[0]``.

        That ordering only carries meaning for a tablet of a strongly-consistent
        keyspace that was learned over V2. An eventually-consistent tablet has no
        leader at all, and a tablet learned over ``TABLETS_ROUTING_V1`` -- which
        reports no ``tablet_version``, so ``tablet_version`` is ``None`` -- has no
        leader ordering either. Callers must establish both of those before
        treating the result as a leader; this property only answers "which
        replica is first, if any".

        Returns ``None`` for a tablet with no replicas rather than raising, so
        callers do not have to guard the lookup themselves.
        """
        for key in self._replica_dict:
            return _host_ids[key]
        return None

    def replica_contains_host_id(self, uuid: Optional[UUID]) -> bool:
        # A host whose id is not yet known (discovery/metadata transitions) is
        # not a replica; treat it as a non-match rather than raising.
        if uuid is None:
            return False
        return uuid.int in self._replica_dict

    def get_replica_shard_id(self, uuid: Optional[UUID]) -> Optional[int]:
        if uuid is None:
            return None
        return self._replica_dict.get(uuid.int)


class Tablets(object):
    def __init__(self, tablets):
        # Instance-only: mutable class-level dicts would be shared across instances.
        self._lock = Lock()
        # (keyspace, table) -> (tablets, last_tokens): one snapshot, replaced whole under _lock
        # and never mutated, so lock-free readers see a matching pair. last_tokens lets bisect skip key=.
        self._tablets = {key: (tlist, [t.last_token for t in tlist]) for key, tlist in tablets.items()}

    def table_has_tablets(self, keyspace, table) -> bool:
        entry = self._tablets.get((keyspace, table))
        return entry is not None and bool(entry[0])

    def get_tablet_for_key(self, keyspace, table, t):
        entry = self._tablets.get((keyspace, table))
        if entry is None:
            return None
        tablets, last_tokens = entry
        token_value = t.value
        try:
            tablet = tablets[bisect_left(last_tokens, token_value)]
        except IndexError:
            return None
        if token_value > tablet.first_token:
            return tablet
        return None

    def drop_tablets(self, keyspace: str, table: Optional[str] = None):
        with self._lock:
            if table is not None:
                self._tablets.pop((keyspace, table), None)
                return

            to_be_deleted = []
            for key in self._tablets.keys():
                if key[0] == keyspace:
                    to_be_deleted.append(key)

            for key in to_be_deleted:
                del self._tablets[key]

    def drop_tablets_by_host_id(self, host_id: Optional[UUID]):
        if host_id is None:
            return
        with self._lock:
            for key, (tablets, _) in list(self._tablets.items()):
                kept = [tablet for tablet in tablets if not tablet.replica_contains_host_id(host_id)]
                if not kept:
                    # Don't leave an empty entry for a table with no tablets left.
                    del self._tablets[key]
                elif len(kept) != len(tablets):
                    self._tablets[key] = (kept, [t.last_token for t in kept])

    def add_tablet(self, keyspace, table, tablet):
        with self._lock:
            key = (keyspace, table)
            # Copy-on-write: lock-free readers in get_tablet_for_key may hold the old snapshot.
            tablets_for_table, last_tokens = self._tablets.get(key, ((), ()))
            tablets_for_table = list(tablets_for_table)
            last_tokens = list(last_tokens)

            # find first overlapping range
            start = bisect_right(last_tokens, tablet.first_token)

            # find last overlapping range
            end = bisect_left(last_tokens, tablet.last_token)
            if end < len(last_tokens) and tablets_for_table[end].first_token >= tablet.last_token:
                end = end - 1

            # Slice assignment replaces the overlap, or inserts when start > end.
            tablets_for_table[start:end + 1] = (tablet,)
            last_tokens[start:end + 1] = (tablet.last_token,)
            self._tablets[key] = (tablets_for_table, last_tokens)
