"""Register OpenSSL DLLs in each disposable Windows wheel-test environment."""

import os
from pathlib import Path
import subprocess
import sys
import sysconfig


def configure(openssl, site_packages):
    binaries = Path(openssl) / 'bin'
    if not binaries.is_dir():
        raise FileNotFoundError(binaries)
    site_packages = Path(site_packages)
    # Keep the DLL-directory handle alive for the interpreter's lifetime.
    # A PATH entry alone is insufficient for PyPy's extension loader.
    (site_packages / '_scylla_wheel_openssl.py').write_text(
        'import os\n_dll_directory = os.add_dll_directory(%r)\n' % str(binaries),
        encoding='utf-8')
    (site_packages / '_scylla_wheel_openssl.pth').write_text(
        'import _scylla_wheel_openssl\n', encoding='utf-8')


def main():
    if os.name != 'nt' or sys.prefix == sys.base_prefix:
        raise RuntimeError('Run this hook in a Windows wheel-test virtualenv')
    configure(os.environ['OPENSSL_DIR'], sysconfig.get_path('purelib'))
    # Start another interpreter so its site machinery loads the new .pth.
    # Fail before pytest if cryptography cannot load its native dependencies.
    subprocess.run([
        sys.executable, '-c',
        'from cryptography.hazmat.primitives import hashes; '
        'assert len(hashes.Hash(hashes.SHA256()).finalize()) == 32',
    ], check=True)


if __name__ == '__main__':
    main()
