"""Exercise test-interpreter DLL setup without requiring Windows."""

import os
import site
import sys
from unittest.mock import Mock

import pytest

from scripts.windows_openssl import configure


def test_site_startup_registers_dlls_and_retains_handle(tmp_path, monkeypatch):
    openssl = tmp_path / 'OpenSSL with spaces'
    binaries = openssl / 'bin'
    binaries.mkdir(parents=True)
    packages = tmp_path / 'site-packages'
    packages.mkdir()
    handle = object()
    register = Mock(return_value=handle)
    monkeypatch.setattr(os, 'add_dll_directory', register, raising=False)
    monkeypatch.setattr(sys, 'path', sys.path.copy())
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
