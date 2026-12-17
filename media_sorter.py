"""
Smart natural episode / chapter sorter ported and extended from NaturalChapterSorter.kt.

Ensures out-of-order playlists such as:
  - "ep-2 सबसे ताकतवर ट्रेनिंग सिस्टम!"
  - "ep-1 सबसे ताकतवर ट्रेनिंग सिस्टम!"
  - "ep-3 सबसे ताकतवर ट्रेनिंग सिस्टम!"
merge cleanly in Episode 1 -> Episode 2 -> Episode 3 order.
"""
from __future__ import annotations

import re
from typing import Callable, List, Optional, Tuple, TypeVar

T = TypeVar("T")

VALID_SORT_MODES = ("smart_episode", "playlist_order", "reverse_order", "title_az")

_EXPLICIT_EP_RE = re.compile(
    r"(?:episode|ep|chapter|chap|ch|part|pt|vol(?:ume)?|book|section|sec|track|lecture|lec|भाग|अध्याय|एपिसोड)[.\s_\-#:\(\[]*(\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_HASH_NUM_RE = re.compile(r"(?:^|\s)#(\d+(?:\.\d+)?)\b")
_LEADING_NUM_RE = re.compile(r"^\s*0*(\d+(?:\.\d+)?)\b")
_ANY_NUM_RE = re.compile(r"(\d+(?:\.\d+)?)")
_TOKEN_RE = re.compile(r"(\d+|\D+)")


def extract_episode_number(title: str) -> Optional[float]:
    """Extract explicit episode/chapter number first, then #N, leading N, or embedded N."""
    if not title:
        return None
    s = str(title).strip()
    m = _EXPLICIT_EP_RE.search(s)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            pass

    m = _HASH_NUM_RE.search(s)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            pass

    # Strip trailing extension if filename
    base = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", s)
    m = _LEADING_NUM_RE.match(base)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            pass

    m = _ANY_NUM_RE.search(base)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            pass
    return None


def natural_tokens_key(name: str) -> Tuple[Tuple[int, object], ...]:
    """Alphanumeric natural sort key ('ep-2' < 'ep-10')."""
    tokens = []
    for tok in _TOKEN_RE.findall((name or "").lower()):
        if tok.isdigit():
            tokens.append((0, int(tok)))
        else:
            tokens.append((1, tok))
    return tuple(tokens)


def sort_media_items(
    items: List[T],
    mode: str = "smart_episode",
    title_fn: Callable[[T], str] = str,
) -> List[T]:
    """Sort media/playlist items according to chosen ordering mode."""
    m = (mode or "smart_episode").strip().lower()
    indexed = list(enumerate(items))
    if m == "playlist_order":
        return [item for _, item in indexed]
    if m == "reverse_order":
        return [item for _, item in reversed(indexed)]
    if m == "title_az":
        return [item for _, item in sorted(indexed, key=lambda x: ((title_fn(x[1]) or "").lower(), x[0]))]

    # Default: smart_episode
    def _key(pair: Tuple[int, T]):
        orig_idx, obj = pair
        title = title_fn(obj) or ""
        ep = extract_episode_number(title)
        has_ep = 0 if ep is not None else 1
        ep_val = ep if ep is not None else float("inf")
        return (has_ep, ep_val, natural_tokens_key(title), orig_idx)

    return [item for _, item in sorted(indexed, key=_key)]
