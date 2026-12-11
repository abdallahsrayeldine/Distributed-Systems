"""Text helpers for the UI tests (no browser needed, so they are unit tested too)."""
import re

TIME = re.compile(r"\b\d\d:\d\d(:\d\d)?\b")


def without_times(text: str) -> str:
    """`text` with clock times (`hh:mm` or `hh:mm:ss`) removed, so a check that a number never
    appears is not fooled by the time a line was shown at (ISSUE-429)."""
    return TIME.sub("", text)
