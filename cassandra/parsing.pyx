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

"""
Module containing the definitions and declarations (parsing.pxd) for parsers.
"""

from cassandra.deserializers cimport Deserializer

cdef class ParseDesc:
    """Description of what structure to parse"""

    def __init__(self, colnames, coltypes, column_encryption_policy, coldescs, deserializers, protocol_version):
        # Row parsers index these per column; reject mismatches up front.
        if len(coltypes) != len(colnames):
            raise ValueError("coltypes must have one entry per column (%d)" % len(colnames))
        if column_encryption_policy and (coldescs is None or len(coldescs) != len(colnames)):
            raise ValueError("coldescs must have one entry per column when a column_encryption_policy is set")
        self.colnames = tuple(colnames)
        self.coltypes = tuple(coltypes)
        self.column_encryption_policy = column_encryption_policy
        self.coldescs = None if coldescs is None else tuple(coldescs)
        # External callers may still pass obj_array() or a list; tuple() is a no-op on tuples.
        self.deserializers = tuple(deserializers)
        # The row parsers read these with unchecked casts and indexing.
        if len(self.deserializers) != len(colnames):
            raise ValueError("deserializers must have one entry per column (%d)" % len(colnames))
        for deserializer in self.deserializers:
            if not isinstance(deserializer, Deserializer):
                raise TypeError("Expected a Deserializer, got %r" % (deserializer,))
        self.protocol_version = protocol_version
        self.rowsize = len(colnames)


cdef class ColumnParser:
    """Decode a ResultMessage into a set of columns"""

    cpdef parse_rows(self, BytesIOReader reader, ParseDesc desc):
        raise NotImplementedError


cdef class RowParser:
    """Parser for a single row"""

    cpdef unpack_row(self, BytesIOReader reader, ParseDesc desc):
        """
        Unpack a single row of data in a ResultMessage.
        """
        # Compat entry point; hot paths call the split methods directly.
        if desc.column_encryption_policy:
            return self.unpack_col_encrypted_row(reader, desc)
        return self.unpack_plain_row(reader, desc)

    cpdef unpack_plain_row(self, BytesIOReader reader, ParseDesc desc):
        """
        Unpack a single row of data in a ResultMessage.
        """
        raise NotImplementedError

    cpdef unpack_col_encrypted_row(self, BytesIOReader reader, ParseDesc desc):
        """
        Unpack a single row of data in a ResultMessage, with column encryption support.
        """
        raise NotImplementedError
