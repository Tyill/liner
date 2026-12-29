#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""Regression tests for ``cpp/liner_broker.h`` (test/cpp/wrapper_lifecycle.cpp, compiled here):
1. setStatusCallback is init-only before the first run() and refused inside a receive callback.
2. stop() answered LNR_ERR_BUSY and setStatusCallback answered LNR_ERR_INVALID_ARG return false at
   once, without waiting.
3. The broker deleted inside its receive callback ends the process (child process).
4. Attempting to replace or clear the status callback while statuses arrive is refused (init-only);
   an empty receive callback is refused.
5. One thread of the client died during its start: the second run() keeps the first callback.
6. run() from several threads at once on a stopped client frees no callback in use.
7. The receive callback gets the topics and the whole message as string views; a callable of
   any kind is accepted; an empty callback or a null function pointer is refused.
8. sendTo and sendAll accept std::string_view slices, const char*, and std::string; empty
   std::string_view is refused cleanly.

Needs a C++17 compiler (``CXX``, else g++ / clang++); skipped when there is none.
The binary is built with ASan+UBSan (plain when they do not link; ``LINER_TEST_SANITIZE=0``
turns them off).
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


def run_standard(cxx: str, lib_path: Path) -> None:
    build_dir = tempfile.mkdtemp(prefix="liner_cpp_wrapper_")
    # The cases expect an empty database.
    db_path, cleanup_db = temp_shared_db("liner_cpp_wrapper_db_")
    try:
        run_binary(cxx, build_dir, lib_path, db_path)
    finally:
        cleanup_db()
        shutil.rmtree(build_dir, ignore_errors=True)


def run_binary(cxx: str, build_dir: str, lib_path: Path, db_path: str) -> None:
    bin_path = Path(build_dir) / "wrapper_lifecycle"
    compile_cmd = [
        cxx,
        "-std=c++17",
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
    # ASan+UBSan for the wrapper code; the library itself is not instrumented.
    sanitize = (
        os.environ.get("LINER_TEST_SANITIZE", "1") != "0" and not os.environ.get("LINER_TEST_VALGRIND")
    )
    variants = [["-fsanitize=address,undefined", "-fno-sanitize-recover=all"], []] if sanitize else [[]]
    for extra in variants:
        proc = subprocess.run(compile_cmd + extra, capture_output=True, text=True, timeout=180)
        if proc.returncode == 0:
            if extra:
                log("built with ASan+UBSan")
            break
        if not extra:
            assert proc.returncode == 0, f"compile failed rc={proc.returncode}\n{proc.stderr}"
        log(f"sanitizer build failed, building without: {proc.stderr.strip()[-300:]}")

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
        f"wrapper_lifecycle failed rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )


def main() -> int:
    lib_path = _resolve_lib_path()
    log(f"using library: {lib_path}")
    cxx = os.environ.get("CXX") or _find_compiler()
    if not cxx:
        log("SKIP: no C++ compiler found (set CXX to run)")
        return 0

    run_standard(cxx, lib_path)
    log("OK: C++ wrapper lifecycle")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
