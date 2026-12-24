#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""Regression tests for ``cpp/liner_broker.h`` (test/cpp/wrapper_lifecycle.cpp, compiled here):
1. A delete the library refuses inside a receive callback keeps the handle and callback state;
   the stop is refused there as well, so the client keeps running on detached callbacks.
2. setStatusCallback refused inside a receive callback keeps the current callback.
3. Move-assignment over such a client keeps the old callback state as well.

Needs a C++ compiler (``CXX``, else g++ / clang++); skipped when there is none.
Set ``LINER_TEST_VALGRIND=1`` to run the binary under valgrind (errors fail the test).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from _support import PROJECT_ROOT, ensure_release_lib, free_port, log, temp_shared_db


def _resolve_lib_path() -> Path:
    env_lib = os.environ.get("LINER_LIB_PATH")
    if env_lib:
        p = Path(env_lib)
        if not p.exists():
            raise RuntimeError(f"LINER_LIB_PATH does not exist: {p}")
        return p
    return ensure_release_lib()


def _find_compiler() -> str | None:
    for cxx in ("g++", "clang++"):
        if shutil.which(cxx):
            return cxx
    return None


def main() -> int:
    lib_path = _resolve_lib_path()
    log(f"using library: {lib_path}")
    cxx = os.environ.get("CXX") or _find_compiler()
    if not cxx:
        log("SKIP: no C++ compiler found (set CXX to run)")
        return 0

    build_dir = tempfile.mkdtemp(prefix="liner_cpp_wrapper_")
    bin_path = Path(build_dir) / "wrapper_lifecycle"
    db_path, cleanup_db = temp_shared_db("liner_cpp_wrapper_db_")
    try:
        compile_cmd = [
            cxx,
            "-std=c++11",
            "-O1",
            "-g",
            "-Wall",
            "-I",
            str(PROJECT_ROOT / "cpp"),
            "-o",
            str(bin_path),
            str(PROJECT_ROOT / "test" / "cpp" / "wrapper_lifecycle.cpp"),
            str(lib_path),
        ]
        proc = subprocess.run(compile_cmd, capture_output=True, text=True, timeout=180)
        assert proc.returncode == 0, f"compile failed rc={proc.returncode}\n{proc.stderr}"

        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = os.pathsep.join(
            p for p in (str(lib_path.parent), env.get("LD_LIBRARY_PATH")) if p
        )
        cmd = [str(bin_path), f"127.0.0.1:{free_port()}", db_path]
        if os.environ.get("LINER_TEST_VALGRIND") and shutil.which("valgrind"):
            cmd = ["valgrind", "-q", "--leak-check=no", "--error-exitcode=9"] + cmd
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300, env=env)
        print(proc.stdout, end="")
        assert proc.returncode == 0, (
            f"wrapper_lifecycle failed rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    finally:
        cleanup_db()
        shutil.rmtree(build_dir, ignore_errors=True)
    log("OK: C++ wrapper lifecycle")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
