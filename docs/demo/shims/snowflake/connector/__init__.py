"""A stand-in for the parts of snowflake-connector-python that fakesnow and fauxflake import, for the browser,
where the real connector (it has compiled parts) cannot be installed. Nothing here talks to Snowflake: queries go
to fakesnow's cursor directly. A submodule not written out here is made on import, and a name read from it is a
placeholder class."""

import importlib.abc
import importlib.machinery
import sys
import types

from . import errors  # noqa: F401
from .connection import SnowflakeConnection  # noqa: F401
from .cursor import DictCursor, ResultMetadata, SnowflakeCursor  # noqa: F401

paramstyle = "pyformat"
apilevel = "2.0"
threadsafety = 2


def connect(*args, **kwargs):  # noqa: ANN002, ANN003, ANN201
    raise NotImplementedError("there is no Snowflake connection in the browser")


class _Placeholder(types.ModuleType):
    def __getattr__(self, name: str):  # noqa: ANN204
        if name.startswith("__"):
            raise AttributeError(name)
        made = type(name, (), {"__init__": lambda self, *a, **k: None})
        setattr(self, name, made)
        return made


class _Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, fullname, path, target=None):  # noqa: ANN001, ANN201, ARG002
        if fullname.startswith("snowflake.connector.") and fullname not in sys.modules:
            for finder in sys.meta_path:
                if finder is not self and hasattr(finder, "find_spec"):
                    try:
                        if finder.find_spec(fullname, path, target) is not None:
                            return None  # (one written out here)
                    except Exception:  # noqa: BLE001, S112
                        continue
            return importlib.machinery.ModuleSpec(fullname, self, is_package=True)
        return None

    def create_module(self, spec):  # noqa: ANN001, ANN201
        module = _Placeholder(spec.name)
        module.__path__ = []
        return module

    def exec_module(self, module) -> None:  # noqa: ANN001
        pass


sys.meta_path.append(_Finder())
