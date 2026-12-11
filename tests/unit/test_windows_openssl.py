"""Exercise test-interpreter DLL setup without requiring Windows."""

import importlib.util
import os
from pathlib import Path
import site
import sys
from unittest.mock import Mock

import pytest

# Wheel tests run outside the source tree: load only this build helper without
# putting the repository's cassandra package ahead of the installed wheel.
source = Path(__file__).resolve().parents[2] / 'scripts/windows_openssl.py'
spec = importlib.util.spec_from_file_location('wheel_windows_openssl', source)
windows_openssl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(windows_openssl)
configure = windows_openssl.configure


def test_site_startup_registers_dlls_and_retains_handle(tmp_path, monkeypatch):
    openssl = tmp_path / 'OpenSSL with spaces'
    binaries = openssl / 'bin'
    binaries.mkdir(parents=True)
    packages = tmp_path / 'site-packages'
    packages.mkdir()
    handle = object()
    register = Mock(return_value=handle)
    monkeypatch.setattr(os, 'add_dll_directory', register, raising=False)
    active_packages = tmp_path / 'active-wheel-site-packages'
    active_packages.mkdir()
    (active_packages / '_scylla_wheel_openssl.py').write_text(
        "raise AssertionError('Imported the active hook instead of the fixture')\n",
        encoding='utf-8')
    monkeypatch.syspath_prepend(str(active_packages))
    monkeypatch.syspath_prepend(str(packages))
    name = '_scylla_wheel_openssl'
    original = sys.modules.pop(name, None)
    try:
        configure(openssl, packages)
        site.addsitedir(str(packages))

        register.assert_called_once_with(str(binaries))
        assert sys.modules[name]._dll_directory is handle
    finally:
        sys.modules.pop(name, None)
        if original is not None:
            sys.modules[name] = original


def test_missing_dll_directory_fails_before_writing(tmp_path):
    with pytest.raises(FileNotFoundError):
        configure(tmp_path / 'missing', tmp_path)
    assert not (tmp_path / '_scylla_wheel_openssl.pth').exists()


def test_cryptography_loads_after_test_dependencies_are_installed():
    # This deliberately fails if cryptography cannot import; TLS test modules
    # must not silently skip all coverage because native DLL loading is broken.
    from cryptography.hazmat.primitives import hashes

    assert len(hashes.Hash(hashes.SHA256()).finalize()) == 32
