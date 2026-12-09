"""Utilities for loading and searching the MovieLens 100K catalogue.

>>> get_movie_id("toy story", {1: "Toy Story (1995)"})
1
>>> get_movie_id("Up", {7: "Up"})
7
>>> get_movie_id("Toy", {1: "Toy Story (1995)"}) is None
True
>>> get_movie_id("", {1: "Toy Story (1995)"}) is None
True
>>> import tempfile
>>> with tempfile.TemporaryDirectory() as directory:
...     path = Path(directory) / "u.item"
...     _ = path.write_bytes("1|Amélie (2001)|x\\n".encode("ISO-8859-1"))
...     load_movie_names(path)[1]
'Amélie (2001)'
"""

from pathlib import Path
import re


def load_movie_names(path: str | Path) -> dict[int, str]:
    """Load MovieLens u.item records, preserving titles and their encoding."""
    movie_names: dict[int, str] = {}
    with Path(path).open("r", encoding="ISO-8859-1", errors="replace") as movie_file:
        for line in movie_file:
            fields = line.rstrip("\r\n").split("|")
            if len(fields) < 2:
                continue
            try:
                movie_id = int(fields[0])
            except ValueError:
                continue
            movie_names[movie_id] = fields[1]
    return movie_names


def _normalise_title(title: str) -> str:
    """Normalise a title, removing only a trailing four-digit release year."""
    without_year = re.sub(r"\s*\(\d{4}\)\s*$", "", title)
    return " ".join(without_year.casefold().split())


def get_movie_id(name: str, movie_names: dict[int, str]) -> int | None:
    """Return the ID for an exact normalised title, or None when absent."""
    if not isinstance(name, str) or not name.strip():
        return None
    wanted = _normalise_title(name)
    for movie_id, title in movie_names.items():
        if _normalise_title(title) == wanted:
            return movie_id
    return None
