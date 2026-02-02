# -*- coding: utf-8 -*-
# # Copyright DataStax, Inc.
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

from cassandra.auth import (Authenticator, PlainTextAuthProvider, PlainTextAuthenticator,
                            SaslAuthProvider, SaslAuthenticator,
                            TransitionalModePlainTextAuthProvider,
                            TransitionalModePlainTextAuthenticator)

from cassandra.sasl import SASLClient, SASLError, QOP

import unittest
from unittest.mock import patch

import pytest


class TestAuthenticator(unittest.TestCase):

    def test_initial_response_defaults_to_none(self):
        assert Authenticator().initial_response() is None


class TestPlainTextAuthProvider(unittest.TestCase):

    def test_new_authenticator(self):
        provider = PlainTextAuthProvider("user", "pass")
        authenticator = provider.new_authenticator("127.0.0.1")
        assert isinstance(authenticator, PlainTextAuthenticator)
        assert authenticator.username == "user"
        assert authenticator.password == "pass"


class TestPlainTextAuthenticator(unittest.TestCase):

    def test_initial_response(self):
        authenticator = PlainTextAuthenticator("user", "pass")
        assert authenticator.initial_response() == b"\x00user\x00pass"

    def test_evaluate_challenge_with_invalid_challenge(self):
        authenticator = PlainTextAuthenticator("user", "pass")
        with pytest.raises(Exception, match="Did not receive a valid challenge"):
            authenticator.evaluate_challenge(b"UNEXPECTED")

    def test_evaluate_challenge_with_unicode_data(self):
        authenticator = PlainTextAuthenticator("johnӁ", "doeӁ")
        assert authenticator.evaluate_challenge(b'PLAIN-START') == "\x00johnӁ\x00doeӁ".encode('utf-8')


class TestTransitionalModePlainTextAuthProvider(unittest.TestCase):

    def test_logs_deprecation_warning(self):
        with self.assertLogs("cassandra.auth", level="WARNING") as logs:
            TransitionalModePlainTextAuthProvider()
        assert len(logs.records) == 1
        assert "will be removed in scylla-driver 4.0" in logs.records[0].getMessage()

    def test_new_authenticator_sends_empty_credentials(self):
        with self.assertLogs("cassandra.auth", level="WARNING"):
            provider = TransitionalModePlainTextAuthProvider()
        authenticator = provider.new_authenticator("127.0.0.1")
        assert isinstance(authenticator, TransitionalModePlainTextAuthenticator)
        assert authenticator.initial_response() == b"\x00\x00"


class TestSaslAuthProvider(unittest.TestCase):

    @patch("cassandra.auth.SASLClient")
    def test_rejects_host_kwarg(self, sasl_client):
        with pytest.raises(ValueError, match="host"):
            SaslAuthProvider(service="cassandra", mechanism="PLAIN", host="127.0.0.1")

    @patch("cassandra.auth.SASLClient")
    def test_new_authenticator_passes_host_and_kwargs(self, sasl_client):
        provider = SaslAuthProvider(service="cassandra", mechanism="PLAIN",
                                    username="user", password="pass")
        authenticator = provider.new_authenticator("127.0.0.1")
        assert isinstance(authenticator, SaslAuthenticator)
        sasl_client.assert_called_once_with("127.0.0.1", "cassandra", "PLAIN",
                                            username="user", password="pass")
        assert authenticator.sasl is sasl_client.return_value


class TestSaslAuthenticator(unittest.TestCase):

    @patch("cassandra.auth.SASLClient")
    def test_defaults_to_gssapi_mechanism(self, sasl_client):
        SaslAuthenticator("127.0.0.1", "cassandra")
        sasl_client.assert_called_once_with("127.0.0.1", "cassandra", "GSSAPI")

    @patch("cassandra.auth.SASLClient")
    def test_delegates_to_sasl_client(self, sasl_client):
        sasl = sasl_client.return_value
        sasl.process.side_effect = [b"initial", b"response"]
        authenticator = SaslAuthenticator("127.0.0.1", "cassandra", mechanism="PLAIN")

        assert authenticator.initial_response() == b"initial"
        sasl.process.assert_called_once_with()

        assert authenticator.evaluate_challenge(b"challenge") == b"response"
        sasl.process.assert_called_with(b"challenge")
        assert sasl.process.call_count == 2


class TestSASLClient(unittest.TestCase):

    def test_plain_mechanism_basic(self):
        client = SASLClient('localhost', service='cassandra', mechanism='PLAIN',
                           username='testuser', password='testpass')
        response = client.process()
        assert response == b'\x00testuser\x00testpass'
        assert client.complete

    def test_plain_mechanism_with_authorization_id(self):
        client = SASLClient('localhost', service='cassandra', mechanism='PLAIN',
                           username='testuser', password='testpass',
                           authorization_id='admin')
        response = client.process()
        assert response == b'admin\x00testuser\x00testpass'
        assert client.complete

    def test_plain_mechanism_unicode(self):
        client = SASLClient('localhost', service='cassandra', mechanism='PLAIN',
                           username='johnӁ', password='doeӁ')
        response = client.process()
        expected = b'\x00' + 'johnӁ'.encode('utf-8') + b'\x00' + 'doeӁ'.encode('utf-8')
        assert response == expected
        assert client.complete

    def test_unknown_mechanism(self):
        with pytest.raises(SASLError, match='Unknown mechanism'):
            SASLClient('localhost', service='cassandra', mechanism='UNKNOWN')

    def test_gssapi_without_kerberos(self):
        # This test verifies proper error handling when kerberos is not installed
        try:
            import kerberos
            pytest.skip('kerberos is installed, skipping this test')
        except ImportError:
            with pytest.raises(SASLError, match='kerberos module not installed'):
                SASLClient('localhost', service='cassandra', mechanism='GSSAPI')

    def test_qop_constants(self):
        assert QOP.AUTH == b'auth'
        assert QOP.AUTH_INT == b'auth-int'
        assert QOP.AUTH_CONF == b'auth-conf'
        assert QOP.all == (b'auth', b'auth-int', b'auth-conf')

    def test_qop_bitmask_conversion(self):
        # Test bitmask to names
        assert QOP.names_from_bitmask(1) == {b'auth'}
        assert QOP.names_from_bitmask(2) == {b'auth-int'}
        assert QOP.names_from_bitmask(4) == {b'auth-conf'}
        assert QOP.names_from_bitmask(7) == {b'auth', b'auth-int', b'auth-conf'}

    def test_dispose_clears_password(self):
        client = SASLClient('localhost', service='cassandra', mechanism='PLAIN',
                           username='testuser', password='secret')
        client.process()
        client.dispose()
        assert client._chosen_mech.password is None


class TestInternalSaslAuthProvider(unittest.TestCase):

    def test_host_passthrough(self):
        sasl_kwargs = {'service': 'cassandra', 'mechanism': 'PLAIN',
                       'username': 'user', 'password': 'pass'}
        provider = SaslAuthProvider(**sasl_kwargs)
        host = 'thehostname'
        authenticator = provider.new_authenticator(host)
        assert authenticator.sasl.host == host

    def test_host_rejected(self):
        sasl_kwargs = {'host': 'something'}
        with pytest.raises(ValueError):
            SaslAuthProvider(**sasl_kwargs)

    def test_initial_response(self):
        sasl_kwargs = {'service': 'cassandra', 'mechanism': 'PLAIN',
                       'username': 'testuser', 'password': 'testpass'}
        provider = SaslAuthProvider(**sasl_kwargs)
        authenticator = provider.new_authenticator('localhost')
        response = authenticator.initial_response()
        assert response == b'\x00testuser\x00testpass'

