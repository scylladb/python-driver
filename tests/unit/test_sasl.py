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

import base64
import importlib.util
import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from cassandra import sasl
from cassandra.auth import GSSAPIAuthenticator, SaslAuthProvider


def test_plain_callback_credentials_and_identity():
    credentials = {'username': 'johnӁ', 'password': 'secretӁ'}
    callback = Mock(side_effect=credentials.__getitem__)
    provider = SaslAuthProvider(service='cassandra', mechanism='PLAIN',
                                callback=callback, identity='adminӁ')
    authenticator = provider.new_authenticator('host')
    assert authenticator.initial_response() == 'adminӁ\x00johnӁ\x00secretӁ'.encode()
    assert [call.args[0] for call in callback.call_args_list] == ['username', 'password']
    authenticator.sasl.dispose()
    assert authenticator.sasl._chosen_mech.password is None


@pytest.mark.parametrize(('mechanism', 'response'), [
    ('ANONYMOUS', b'Anonymous, None'), ('EXTERNAL', b''),
    ('CRAM-MD5', None), ('DIGEST-MD5', None),
])
def test_provider_retains_other_mechanisms(mechanism, response):
    authenticator = SaslAuthProvider(service='cassandra', mechanism=mechanism,
                                     username='user', password='secret').new_authenticator('host')
    assert authenticator.initial_response() == response


def test_cram_md5_rfc2195_vector():
    # https://www.rfc-editor.org/rfc/rfc2195#section-2
    client = sasl.SASLClient('host', mechanism='CRAM-MD5', username='tim',
                             password='tanstaaftanstaaf')
    assert client.process() is None
    assert client.process(b'<1896.697170952@postoffice.reston.mci.net>') == (
        b'tim b913a602c7eda7a495b4e6e7334d3890')
    assert client.complete
    client.dispose()
    assert client._chosen_mech.password is None


def test_digest_md5_rfc2831_vector_and_server_authentication():
    # https://www.rfc-editor.org/rfc/rfc2831#section-4
    client = sasl.SASLClient('elwood.innosoft.com', service='imap', mechanism='DIGEST-MD5',
                             username='chris', password='secret')
    challenge = (b'realm="elwood.innosoft.com",nonce="OA6MG9tEQGm2hh",'
                 b'qop="auth",algorithm=md5-sess,charset=utf-8')
    with patch('cassandra.sasl.random.random', return_value='0.OA6MHXh6VqTrRk'):
        response = client.process(challenge)
    assert b'response=d388dad90d4bbd760a152321f2143af7' in response
    assert b'digest-uri="imap/elwood.innosoft.com"' in response
    assert b'cnonce="OA6MHXh6VqTrRk"' in response
    assert not client.complete
    with pytest.raises(sasl.SASLProtocolException, match='Invalid server auth response'):
        client.process(b'rspauth=00000000000000000000000000000000')
    assert not client.complete
    assert client.process(b'rspauth=ea40f60335c427b5527b84dbabcdfffd') is None
    assert client.complete
    client.dispose()
    assert client._chosen_mech.password is None
    assert client._chosen_mech.key_hash is None


def test_mechanism_selection_filters_and_delegated_messages():
    client = sasl.SASLClient('host', service='cassandra', username='user', password='secret')
    with pytest.raises(sasl.SASLError, match='not been chosen'):
        client.process()
    client.choose_mechanism(['UNKNOWN', 'ANONYMOUS', 'PLAIN', 'CRAM-MD5'],
                            allow_anonymous=False, allow_plaintext=False)
    assert client.mechanism == 'CRAM-MD5'
    assert client.wrap(b'outgoing') == b'outgoing'
    assert client.unwrap(b'incoming') == b'incoming'
    assert client.qop == sasl.QOP.AUTH
    with pytest.raises(sasl.SASLError, match='required properties'):
        client.choose_mechanism(['ANONYMOUS', 'PLAIN'], allow_plaintext=False,
                                allow_anonymous=False)


@pytest.fixture
def kerberos_client(monkeypatch):
    kerberos = Mock(AUTH_GSS_COMPLETE=1)
    kerberos.authGSSClientInit.return_value = (1, 'context')
    monkeypatch.setattr(sasl, 'kerberos', kerberos, raising=False)
    monkeypatch.setattr(sasl, 'have_kerberos', True)
    monkeypatch.setitem(sasl.mechanisms, 'GSSAPI', sasl.GSSAPIMechanism)

    def create(**kwargs):
        return sasl.SASLClient('host', service='cassandra', mechanism='GSSAPI', **kwargs), kerberos
    return create


@pytest.mark.parametrize(('authorization_id', 'negotiated_user'), [
    (None, '用户Ӂ🙂@REALM'), ('代理Ӂ🙂', 'ignored'), ('admin', 'ignored'),
    ('', 'user@REALM'), (None, ''),
])
def test_gssapi_negotiation_preserves_utf8_identity(kerberos_client, authorization_id,
                                                  negotiated_user):
    client, kerberos = kerberos_client(authorization_id=authorization_id,
                                       principal='login@REALM', qops=['auth'])
    kerberos.authGSSClientResponse.side_effect = [
        base64.b64encode(b'initial-token'),
        base64.b64encode(b'\x01\x00\x10\x00'),  # AUTH, 4096-byte server buffer
        base64.b64encode(b'wrapped-token'),
    ]
    kerberos.authGSSClientStep.return_value = 1
    kerberos.authGSSClientUserName.return_value = negotiated_user
    assert client.process() == b'initial-token'
    assert client.process(b'authentication-token') == b''
    assert not client.complete
    assert client.process(b'security-layer-token') == b'wrapped-token'
    assert client.complete
    expected_id = authorization_id or negotiated_user
    encoded = kerberos.authGSSClientWrap.call_args.args[1]
    assert base64.b64decode(encoded) == b'\x01\x00\x10\x00' + expected_id.encode('utf-8')
    kerberos.authGSSClientInit.assert_called_once_with(service='cassandra@host',
                                                     principal='login@REALM')
    client.dispose()
    kerberos.authGSSClientClean.assert_called_once_with('context')


@pytest.mark.parametrize(('qop', 'protect'), [(sasl.QOP.AUTH_INT, 0), (sasl.QOP.AUTH_CONF, 1)])
def test_gssapi_security_layer_wrap_and_unwrap(kerberos_client, qop, protect):
    client, kerberos = kerberos_client()
    client._chosen_mech.qop = qop
    kerberos.authGSSClientResponse.return_value = base64.b64encode(b'protected')
    assert client.wrap(b'outgoing') == b'protected'
    kerberos.authGSSClientWrap.assert_called_once_with(
        'context', base64.b64encode(b'outgoing').decode('ascii'), None, protect)
    kerberos.authGSSClientResponse.return_value = base64.b64encode(b'plaintext')
    kerberos.authGSSClientResponseConf.return_value = protect
    assert client.unwrap(b'incoming') == b'plaintext'
    kerberos.authGSSClientUnwrap.assert_called_once_with(
        'context', base64.b64encode(b'incoming').decode('ascii'))
    if protect:
        kerberos.authGSSClientResponseConf.return_value = 0
        with pytest.raises(Exception, match='confidentiality requested'):
            client.unwrap(b'unprotected')


@pytest.mark.parametrize('challenge', [b'\x01\x00', b'\x04\x00\x10\x00'])
def test_gssapi_rejects_malformed_or_incompatible_security_layer(kerberos_client, challenge):
    client, kerberos = kerberos_client(qops=['auth'])
    client._chosen_mech._have_negotiated_details = True
    client._chosen_mech.user = 'user'
    kerberos.authGSSClientResponse.return_value = base64.b64encode(challenge)
    with pytest.raises(sasl.SASLProtocolException):
        client.process(b'security-layer-token')
    assert not client.complete
    kerberos.authGSSClientWrap.assert_not_called()


def test_dse_gssapi_delegation(kerberos_client):
    _, kerberos = kerberos_client()
    authenticator = GSSAPIAuthenticator('host', 'cassandra', ['auth'], {'principal': 'user@REALM'})
    kerberos.authGSSClientResponse.return_value = base64.b64encode(b'initial-token')
    assert authenticator.get_mechanism() == b'GSSAPI'
    assert authenticator.evaluate_challenge(b'GSSAPI-START') == b'initial-token'
    kerberos.authGSSClientInit.assert_called_with(service='cassandra@host', principal='user@REALM')


@pytest.mark.parametrize('modern', [False, True])
def test_optional_windows_bindings_support_both_method_names(monkeypatch, modern):
    username = Mock()
    binding = SimpleNamespace(**({'authGSSClientUserName': username} if modern else
                                 {'authGSSClientUsername': username}))
    monkeypatch.setitem(sys.modules, 'kerberos', None)
    monkeypatch.setitem(sys.modules, 'winkerberos', binding)
    with patch('platform.system', return_value='Windows'):
        spec = importlib.util.spec_from_file_location('_windows_sasl_test', sasl.__file__)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    assert module.kerberos.authGSSClientUserName is username
    assert module.mechanisms['GSSAPI'] is module.GSSAPIMechanism


def test_kerberos_bindings_remain_optional(monkeypatch):
    monkeypatch.setitem(sys.modules, 'kerberos', None)
    monkeypatch.setitem(sys.modules, 'winkerberos', None)
    spec = importlib.util.spec_from_file_location('_no_kerberos_sasl_test', sasl.__file__)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    client = module.SASLClient('host', mechanism='PLAIN', username='user', password='pass')
    assert client.process() == b'\x00user\x00pass'
    with pytest.raises(module.SASLError, match='kerberos module not installed'):
        module.SASLClient('host', mechanism='GSSAPI')
    client = module.SASLClient('host', username='user', password='pass')
    with pytest.warns(module.SASLWarning, match='kerberos module not installed'):
        client.choose_mechanism(['GSSAPI', 'PLAIN'])
    assert client.mechanism == 'PLAIN'
