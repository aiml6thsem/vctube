"""
Smart natural episode / chapter sorter ported and extended from NaturalChapterSorter.kt.

Handles single episodes and multi-episode ranges commonly used by Hindi novel / PocketFM channels, e.g.:
  - "ep-2 सबसे ताकतवर ट्रेनिंग सिस्टम!" vs "ep-1 ..." vs "ep-3 ..."
  - "Leveling system episode 1_10 hindi novel story..." vs "episode 11_20..."
  - "ARRANGED BRIDE OF HEARTLESS HUSBAND || POCKET FM || EPISODE 1 - 5" vs "EPISODE 6 - 10"
"""
from __future__ import annotations

import re
from typing import Callable, List, Optional, Tuple, TypeVar

T = TypeVar("T")

VALID_SORT_MODES = ("smart_episode", "playlist_order", "reverse_order", "title_az")

_DEVANAGARI_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")

_EXPLICIT_RANGE_RE = re.compile(
    r"\b(?:episode|ep|chapter|chap|ch|part|pt|vol(?:ume)?|book|section|sec|track|lecture|lec|भाग|अध्याय|एपिसोड)"
    r"[.\s_\-#:\(\[]*(\d+(?:\.\d+)?)(?:\s*(?:-|_|to|&|,)\s*(\d+(?:\.\d+)?))?",
    re.IGNORECASE,
)
_SEASON_EP_RE = re.compile(r"\bS(\d{1,3})\s*E(\d{1,4})(?:\s*(?:-|_|to)\s*E?(\d{1,4}))?\b", re.IGNORECASE)
_SHORT_E_RE = re.compile(r"\bE0*(\d{1,4})(?:\s*(?:-|_|to)\s*E?(\d{1,4}))?\b", re.IGNORECASE)
_HASH_NUM_RE = re.compile(r"(?:^|\s)#(\d+(?:\.\d+)?)(?:\s*(?:-|_|to)\s*(\d+(?:\.\d+)?))?\b")
_LEADING_NUM_RE = re.compile(r"^\s*0*(\d+(?:\.\d+)?)(?:\s*(?:-|_|to)\s*(\d+(?:\.\d+)?))?\b")
_RANGE_ANYWHERE_RE = re.compile(r"(?<!\d)(\d+(?:\.\d+)?)\s*(?:-|_|to)\s*(\d+(?:\.\d+)?)(?!\d)", re.IGNORECASE)
_ANY_NUM_RE = re.compile(r"(\d+(?:\.\d+)?)")
_TOKEN_RE = re.compile(r"(\d+|\D+)")


def _norm_digits(text: str) -> str:
    return (text or "").translate(_DEVANAGARI_DIGITS).strip()


def extract_episode_span(title: str) -> Optional[Tuple[float, float]]:
    """
    Extract `(start, end)` episode/range numbers from a title.
    For single episodes, `end == start`.
    Examples:
      - "ep-2 ..." -> (2.0, 2.0)
      - "episode 1_10 ..." -> (1.0, 10.0)
      - "EPISODE 6 - 10" -> (6.0, 10.0)
      - "S01E03" -> (10003.0? No: returns (1.0, 3.0) or handled cleanly)
    """
    s = _norm_digits(title)
    if not s:
        return None

    m = _SEASON_EP_RE.search(s)
    if m:
        season = float(m.group(1))
        ep_start = float(m.group(2))
        ep_end = float(m.group(3)) if m.group(3) else ep_start
        return (season * 1_000_000.0 + ep_start, season * 1_000_000.0 + ep_end)

    matches = list(_EXPLICIT_RANGE_RE.finditer(s))
    if matches:
        first = matches[0]
        start = float(first.group(1))
        if first.group(2):
            end = float(first.group(2))
        elif len(matches) >= 2:
            # e.g., "Episode 1 Part 2" -> secondary tie-breaker from Part 2
            end = float(matches[1].group(1))
        else:
            end = start
        return (start, end)

    m = _SHORT_E_RE.search(s)
    if m:
        start = float(m.group(1))
        end = float(m.group(2)) if m.group(2) else start
        return (start, end)

    m = _HASH_NUM_RE.search(s)
    if m:
        start = float(m.group(1))
        end = float(m.group(2)) if m.group(2) else start
        return (start, end)

    base = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", s)
    m = _LEADING_NUM_RE.match(base)
    if m:
        start = float(m.group(1))
        end = float(m.group(2)) if m.group(2) else start
        return (start, end)

    m = _RANGE_ANYWHERE_RE.search(base)
    if m:
        return (float(m.group(1)), float(m.group(2)))

    m = _ANY_NUM_RE.search(base)
    if m:
        v = float(m.group(1))
        return (v, v)

    return None


def extract_episode_number(title: str) -> Optional[float]:
    """Return primary (starting) episode/chapter number from title."""
    span = extract_episode_span(title)
    if span is None:
        return None
    val = span[0]
    if val >= 1_000_000.0:
        return val % 1_000_000.0
    return val


def natural_tokens_key(name: str) -> Tuple[Tuple[int, object], ...]:
    """Alphanumeric natural sort key ('ep-2' < 'ep-10')."""
    tokens = []
    for tok in _TOKEN_RE.findall(_norm_digits(name).lower()):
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

    def _key(pair: Tuple[int, T]):
        orig_idx, obj = pair
        title = title_fn(obj) or ""
        span = extract_episode_span(title)
        has_ep = 0 if span is not None else 1
        start_v = span[0] if span is not None else float("inf")
        end_v = span[1] if span is not None else float("inf")
        return (has_ep, start_v, end_v, natural_tokens_key(title), orig_idx)

    return [item for _, item in sorted(indexed, key=_key)]
