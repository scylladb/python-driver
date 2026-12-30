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

import os
import subprocess
import sys
import sysconfig
from importlib.machinery import EXTENSION_SUFFIXES

import cassandra


def test_compiled_modules_keep_gil_disabled():
    """Importing a compiled module must not re-enable the GIL (#1357)."""
    # Nothing to check on a GIL build. Not a skip: CASS_DRIVER_NO_SKIP turns
    # skips into failures.
    if not sysconfig.get_config_var("Py_GIL_DISABLED"):
        return

    modules = set()
    for package in ("cassandra", "cassandra.io"):
        path = os.path.join(cassandra.__path__[0], *package.split(".")[1:])
        modules.update(package + "." + name.split(".")[0] for name in os.listdir(path)
                       if name.endswith(tuple(EXTENSION_SUFFIXES)))
    assert modules, "no compiled modules found in %s" % cassandra.__path__[0]

    # A fresh interpreter: modules this test run already imported would not warn
    # again. ImportError is fine (an optional extension whose library is
    # missing); only the GIL warning, turned into an error, fails the import.
    script = (
        "import importlib, sys\n"
        "for m in sys.argv[1:]:\n"
        "    try: importlib.import_module(m)\n"
        "    except ImportError: pass\n"
        "assert not sys._is_gil_enabled()\n"
    )
    subprocess.run(
        [sys.executable, "-W", "error:The global interpreter lock:RuntimeWarning",
         "-c", script] + sorted(modules),
        check=True, env=dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path)))
