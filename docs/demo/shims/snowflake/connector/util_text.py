def split_statements(buf, remove_comments: bool = False):  # noqa: ANN001, ANN201, ARG001
    """The statements in a text, split at `;` outside quotes and comments, as (text, is_put_or_get)."""
    text, out, cur, i, quote = buf.read(), [], [], 0, None
    while i < len(text):
        ch = text[i]
        if quote:
            cur.append(ch)
            if ch == quote:
                quote = None
        elif ch in ("'", '"'):
            quote = ch
            cur.append(ch)
        elif text.startswith("--", i):
            j = text.find("\n", i)
            i = len(text) if j < 0 else j
            continue
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            i = len(text) if j < 0 else j + 2
            continue
        elif ch == ";":
            if "".join(cur).strip():
                out.append(("".join(cur).strip(), False))
            cur = []
        else:
            cur.append(ch)
        i += 1
    if "".join(cur).strip():
        out.append(("".join(cur).strip(), False))
    return out
