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

"""Immutable decoder snapshots and provenance for prepared metadata."""

import logging
from threading import Lock
from types import MappingProxyType

from cassandra.protocol import (
    ResultMessage,
    _class_attribute,
    _prepared_metadata_cache_config,
    _prepared_metadata_result_attributes,
)


# Preserve the logger used for prepared-decoder fallback diagnostics.
log = logging.getLogger('cassandra.cluster')

_PREPARED_METADATA_HANDLER_SNAPSHOTS = {}
_PREPARED_METADATA_HANDLER_SNAPSHOT_LOCK = Lock()


def _same_decoder_config(current, expected):
    """Compare captured decoder objects without application equality."""
    # Compare the seven fields emitted by the producer. A new field
    # needs an explicit comparison before it is safe.
    if len(current) != 7 or len(expected) != 7:
        return False
    if (current[1] is not expected[1]
            or current[4] is not expected[4]
            or current[6] is not expected[6]):
        return False
    for index in (0, 2, 3, 5):
        entries, expected_entries = current[index], expected[index]
        if len(entries) != len(expected_entries):
            return False
        if any(key is not expected_key or value is not expected_value
               for (key, value), (expected_key, expected_value)
               in zip(entries, expected_entries)):
            return False
    return True


def protocol_handler_snapshot(protocol_handler):
    """
    Freeze the result-decoder configuration of a driver-owned handler.

    The public handler maps are intentionally customizable. Only the
    canonical driver-owned configuration is eligible: application
    changes fall back to full metadata because arbitrary decoder class
    state cannot be frozen safely. An eligible prepared future receives
    a private snapshot so a later source mutation cannot produce a
    hybrid old-metadata/new-decoder request.

    Custom or modified handlers are returned unchanged and remain
    ineligible for skip-metadata.
    """
    try:
        handler_vars = vars(protocol_handler)
    except TypeError:
        log.debug(
            "Cannot inspect protocol handler %r; prepared executions will "
            "request full result metadata.", protocol_handler,
            exc_info=True)
        return protocol_handler

    if handler_vars.get('_prepared_metadata_handler_snapshot'):
        return protocol_handler

    handler_token = handler_vars.get('_prepared_metadata_cache_token')
    if handler_token is None:
        return protocol_handler

    try:
        message_types = dict(protocol_handler.message_types_by_opcode)
        result_message_type = message_types[ResultMessage.opcode]
        if not isinstance(result_message_type, type):
            return protocol_handler
        type_codes = dict(getattr(result_message_type, 'type_codes', {}))
        cqltypes_by_code = dict(
            getattr(result_message_type, '_cqltypes_by_code', {}))
        decode_message = _class_attribute(
            protocol_handler, 'decode_message')
        result_attributes = \
            _prepared_metadata_result_attributes(result_message_type)
        column_encryption_policy = getattr(
            protocol_handler, 'column_encryption_policy', None)
        handler_config = _prepared_metadata_cache_config(
            protocol_handler,
            result_message_type,
            message_types,
            type_codes,
            cqltypes_by_code,
            decode_message,
            result_attributes,
            column_encryption_policy,
        )
        canonical_config = handler_vars.get(
            '_prepared_metadata_cache_config')
        if (canonical_config is None
                or not _same_decoder_config(handler_config, canonical_config)):
            return protocol_handler
        # Keep the actual objects alive while their identities are used.
        cache_key = (handler_token, handler_config)
    except Exception:
        log.debug(
            "Cannot validate protocol handler %r; prepared executions will "
            "request full result metadata.", protocol_handler,
            exc_info=True)
        return protocol_handler

    with _PREPARED_METADATA_HANDLER_SNAPSHOT_LOCK:
        try:
            cached = _PREPARED_METADATA_HANDLER_SNAPSHOTS.get(
                protocol_handler)
            if (cached is not None and cached[0][0] is handler_token
                    and _same_decoder_config(cached[0][1], handler_config)):
                return cached[1]
        except Exception:
            log.debug(
                "Cannot compare the cached protocol handler snapshot for %r; "
                "prepared executions will request full result metadata.",
                protocol_handler, exc_info=True)
            return protocol_handler

        try:
            result_attrs = dict(result_attributes)
            result_attrs.update({
                '__module__': result_message_type.__module__,
                'type_codes': MappingProxyType(type_codes),
                '_cqltypes_by_code': MappingProxyType(cqltypes_by_code),
            })
            result_snapshot = type(
                '_%sPreparedMetadataSnapshot' %
                result_message_type.__name__,
                (result_message_type,),
                result_attrs,
            )

            message_types[ResultMessage.opcode] = result_snapshot
            handler_attrs = {
                '__module__': protocol_handler.__module__,
                'message_types_by_opcode': MappingProxyType(message_types),
                'column_encryption_policy': column_encryption_policy,
                '_prepared_metadata_cache_token': object(),
                '_prepared_metadata_handler_snapshot': True,
            }
            if decode_message is not None:
                handler_attrs['decode_message'] = decode_message
            snapshot = type(
                '%sPreparedMetadataSnapshot' %
                protocol_handler.__name__,
                (protocol_handler,),
                handler_attrs,
            )
        except Exception:
            log.debug(
                "Cannot freeze protocol handler %r; prepared executions will "
                "request full result metadata.", protocol_handler,
                exc_info=True)
            return protocol_handler
        # Keep only the latest source configuration in the shared cache.
        # Futures retain any older snapshot they are already using.
        _PREPARED_METADATA_HANDLER_SNAPSHOTS[protocol_handler] = (
            cache_key, snapshot)
        return snapshot


def decoder_context(protocol_handler, cluster_context):
    """
    Return cache provenance for a frozen driver-owned protocol handler.

    Custom subclasses can mutate ``message_types_by_opcode`` and their
    result type maps in place. Class identity alone therefore cannot
    prove that cached column descriptors are still valid. Eligible
    handlers are copied into a cached snapshot with read-only maps;
    inherited tokens deliberately do not opt a custom subclass into
    skip-metadata.
    """
    # ``None`` marks a client-side metadata transition. Responses
    # decoded while the transition is in progress must never become
    # eligible for skip-metadata, even if another execute observes the
    # same marker.
    if cluster_context is None:
        return None

    try:
        handler_vars = vars(protocol_handler)
    except TypeError:
        return None
    if not handler_vars.get('_prepared_metadata_handler_snapshot'):
        return None

    return (
        handler_vars['_prepared_metadata_cache_token'],
        protocol_handler,
        cluster_context,
    )


def session_handler(session, protocol_handler):
    """
    Return the Session's immutable snapshot for ``protocol_handler``.

    The Session's cache holds one handler. While that entry is retained,
    in-place source changes do not replace its snapshot. Selecting another
    handler, including an explicit EXECUTE override, replaces the entry.
    Returning to an earlier handler captures its current configuration;
    a modified built-in configuration cannot create an eligible snapshot.
    """
    session_vars = vars(session)
    cached = session_vars.get('_prepared_metadata_handler_cache')
    if (cached is not None
            and (cached[0] is protocol_handler
                 or cached[1] is protocol_handler)):
        return cached[1]

    snapshot = protocol_handler_snapshot(protocol_handler)
    # Snapshot construction may run concurrently or inspect application
    # state. Keep it outside the lock, then preserve a same-handler
    # snapshot published while this caller was capturing its candidate.
    with _PREPARED_METADATA_HANDLER_SNAPSHOT_LOCK:
        cached = session_vars.get('_prepared_metadata_handler_cache')
        if (cached is not None
                and (cached[0] is protocol_handler
                     or cached[1] is protocol_handler)):
            return cached[1]
        session_vars['_prepared_metadata_handler_cache'] = (
            protocol_handler, snapshot)
        return snapshot
