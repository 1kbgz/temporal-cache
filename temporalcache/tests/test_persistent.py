# *****************************************************************************
#
# Copyright (c) 2021, the temporal-cache authors.
#
# This file is part of the temporal-cache library, distributed under the terms of
# the Apache License 2.0.  The full license can be found in the LICENSE file.
#
import datetime
import os
import subprocess
import sys
from tempfile import NamedTemporaryFile


def test_persistent_keys_survive_process_restart(tmp_path):
    program = """
import sys
from temporalcache.persistent_lru_cache import persistent_lru_cache

@persistent_lru_cache(sys.argv[1])
def identify(*args, **kwargs):
    return sys.argv[2]

assert identify("abc", 42) == "first"
assert identify("abc", label="xyz") == "first"
assert identify("abc", "label", "xyz") == "first"
assert identify.cache_info().currsize == 3
"""
    for seed, name in [("1", "first"), ("2", "second")]:
        subprocess.run(
            [sys.executable, "-c", program, str(tmp_path / "cache"), name],
            check=True,
            env=dict(os.environ, PYTHONHASHSEED=seed),
        )


if os.name != "nt":

    class TestExpire:
        def setup_method(self):
            self._olddatetime = datetime.datetime

            class NewDateTime(datetime.datetime):
                @classmethod
                def now(cls, tz=None):
                    ret = self._now + self._delay
                    print(self._now)
                    print(ret)
                    return ret

            datetime.__dict__["datetime"] = NewDateTime

        def teardown_method(self):
            datetime.__dict__["datetime"] = self._olddatetime

        def test_blank(self):
            from random import random

            from temporalcache import expire

            self._now = datetime.datetime(2018, 1, 1, 1, 1, 0)
            self._delay = datetime.timedelta(seconds=0)

            with NamedTemporaryFile() as f:

                @expire(1, persistent=f.name, maxsize=2)
                def foo(test):
                    return random()

                print("running first")
                x = foo("a")
                print("checking cached")
                assert x == foo("a")
                foo("b")
                foo("c")
                x = foo("d")

                # expire
                self._delay = datetime.timedelta(seconds=2)
                print("checking cache expired")
                assert x != foo("d")
                print("success")
