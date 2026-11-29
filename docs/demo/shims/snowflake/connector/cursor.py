from typing import NamedTuple


class ResultMetadata(NamedTuple):
    name: str
    type_code: int
    display_size: int | None
    internal_size: int | None
    precision: int | None
    scale: int | None
    is_nullable: bool
    type_name: str = ""  # (the Snowflake type, as Snowflake names it: not in the real connector's)

    @classmethod
    def from_column(cls, col: dict) -> "ResultMetadata":
        kind = str(col.get("type") or "").upper()
        return cls(name=col["name"], type_code=_CODES.get(kind, 2), display_size=None, internal_size=col.get("length"),
                   precision=col.get("precision"), scale=col.get("scale"), is_nullable=bool(col.get("nullable", True)),
                   type_name=kind)


_CODES = {"FIXED": 0, "REAL": 1, "TEXT": 2, "DATE": 3, "TIMESTAMP": 4, "VARIANT": 5, "TIMESTAMP_LTZ": 6,
          "TIMESTAMP_TZ": 7, "TIMESTAMP_NTZ": 8, "OBJECT": 9, "ARRAY": 10, "BINARY": 11, "TIME": 12, "BOOLEAN": 13}


class SnowflakeCursor:
    pass


class DictCursor(SnowflakeCursor):
    pass
