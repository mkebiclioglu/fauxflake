class SnowflakeConverter:
    """Only what binding a parameter into the statement text needs."""

    def __init__(self, *args, **kwargs) -> None:  # noqa: ANN002, ANN003
        pass

    def to_snowflake(self, value):  # noqa: ANN001, ANN201
        return value

    def escape(self, value):  # noqa: ANN001, ANN201
        return value.replace("\\", "\\\\").replace("'", "\\'") if isinstance(value, str) else value

    def quote(self, value):  # noqa: ANN001, ANN201
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, float)):
            return repr(value)
        return f"'{value}'"
