"""Two-layer passive keyword library for headless group messages.

涛爸 2026-12-11: a group message with no @ and no bot name can still
be relevant.  Keywords are only a trigger to *read and evaluate* the
context; they never force a reply.  The agent still applies the
three-step rule (recognise -> evaluate -> decide), so third-person
talk and messages clearly aimed at someone else are closed without a
reply and fed back as irrelevant.

Layers:

* Permanent keywords are manually maintained per bot: bot names,
  ``QQ_BRIDGE_KEYWORDS_PERMANENT``, an optional
  ``QQ_BRIDGE_KEYWORDS_FILE`` (JSON ``{"permanent": [...]}`` or one
  word per line), and ``state["keyword_permanent"]`` (written by the
  ``--keyword-add-permanent`` CLI / cloud API).  The 小平安 profile
  defaults apply only when 小平安 is one of this bot's names, so
  another bot never inherits 小平安's identity words by accident.
* Temporary keywords are self-expanded from current projects and
  recently answered conversations.  They live in
  ``state["keyword_temp"]`` with source/created/last-hit/expiry,
  hit counts and a weight.  Lifecycle （涛爸定版）: initial life is
  seven days (``expires_at = created_at + 7d``); each *headless*
  hit (no @, no name) adds exactly 48 hours to ``expires_at`` (it
  does not reset the clock to a week); @/name messages containing
  the word do not extend it.  Expired words are pruned at gateway
  intake and by the periodic claim sweep.  Capacity defaults to
  200; overflow evicts the lowest-weight / least-hit / oldest rows.
  Repeated irrelevant feedback removes a word early.

Credential-shaped words are never stored in either layer.
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Iterable

PERMANENT_KEY = "keyword_permanent"
TEMP_KEY = "keyword_temp"
RECENT_HITS_KEY = "keyword_recent_hits"

TEMP_TTL_SECONDS = 7 * 24 * 3600
TEMP_HIT_EXTENSION_SECONDS = 48 * 3600
TEMP_CAPACITY = 200
IRRELEVANT_REMOVE_THRESHOLD = 3
RECENT_HITS_CAP = 30

# 小平安 (W3 技术总监） profile.  Applied only for that bot; every
# other bot builds its own permanent layer from its identity,
# profession, specialty and project details.
XIAOPINGAN_PERMANENT = (
    "小平安", "平安", "技术总监", "CTO", "W3",
    "云桥", "桥", "织梦", "画布", "寻址", "mesh", "claim",
    "fence", "QQ bot", "QQ机器人", "技术群", "网关", "队列",
    "认领", "占位", "引用消息", "关键词",
)

_TEAM_NAMES = (
    "曦仔", "小月亮", "小聪明", "小倔牛", "小星星", "小恶魔",
    "小灵光", "小铁柱", "小旋风", "小喇叭", "涛爸", "涛哥",
)

# Generic words carry no addressing signal; they never enter the
# temporary layer (a manually configured permanent word is the
# operator's explicit choice and is only credential-checked).
_GENERIC_TEMP = {
    "这个", "那个", "什么", "怎么", "如何", "可以", "现在", "已经",
    "还是", "就是", "不是", "没有", "进行", "处理", "问题", "消息",
    "回复", "测试", "一下", "一个", "我们", "你们", "他们", "自己",
    "需要", "应该", "可能", "时候", "事情", "工作", "项目", "功能",
    "版本", "系统", "模块", "用户", "大家", "今天", "明天", "昨天",
    "知道", "觉得", "看看", "帮忙", "确认", "完成", "开始", "继续",
    "the", "and", "for", "with", "this", "that", "from", "have",
    "will", "your", "you", "are", "was", "were", "been", "has",
    "had", "not", "but", "all", "can", "her", "was", "one", "our",
    "out", "day", "get", "has", "him", "his", "how", "man", "new",
    "now", "old", "see", "two", "way", "who", "boy", "did", "its",
    "let", "put", "say", "she", "too", "use", "test", "done",
    "ok", "yes", "no", "hi", "hello", "thanks", "please",
}

_CREDENTIAL_MARKERS = (
    "token", "secret", "password", "passwd", "api_key", "apikey",
    "api-key", "private_key", "private key", "credential",
    "bearer ", "cookie", "sessionid", "appsecret", "access_key",
    "密钥", "密码", "验证码", "令牌", "私钥", "凭证",
)


def _now(now: float | None) -> float:
    return time.time() if now is None else float(now)


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def temp_ttl_seconds() -> float:
    return max(3600.0, float(_env_int(
        "QQ_BRIDGE_KEYWORD_TEMP_TTL_SECONDS", TEMP_TTL_SECONDS)))


def temp_hit_extension_seconds() -> float:
    return max(0.0, float(_env_int(
        "QQ_BRIDGE_KEYWORD_TEMP_HIT_EXTENSION_SECONDS",
        TEMP_HIT_EXTENSION_SECONDS)))


def temp_capacity() -> int:
    return max(1, _env_int(
        "QQ_BRIDGE_KEYWORD_TEMP_CAPACITY", TEMP_CAPACITY))


def normalize_keyword(word) -> str:
    """Canonical stored form: trimmed, inner whitespace collapsed."""
    return re.sub(r"\s+", " ", str(word or "")).strip(" \t\r\n，,。；;：:、")


def _key(word: str) -> str:
    return normalize_keyword(word).casefold()


def is_credential_like(word: str) -> bool:
    text = normalize_keyword(word)
    low = text.casefold()
    if any(marker in low for marker in _CREDENTIAL_MARKERS):
        return True
    # URLs, e-mail addresses, long hex/base64 blobs and bare long
    # numbers are identifiers/secrets, not addressing keywords.
    if "://" in text or "@" in text and "." in text:
        return True
    compact = re.sub(r"[\s_-]", "", text)
    if len(compact) >= 24 and re.fullmatch(r"[0-9a-fA-F]+", compact):
        return True
    if len(compact) >= 32 and re.fullmatch(r"[A-Za-z0-9+/=]+", compact):
        return True
    if re.fullmatch(r"\d{6,}", compact):
        return True
    return False


def validate_keyword(word, *, temporary: bool = False) -> str | None:
    """Return the normalized keyword, or None when it must not store."""
    text = normalize_keyword(word)
    if not text or len(text) > 64:
        return None
    if is_credential_like(text):
        return None
    if temporary:
        # Temporary words need real signal: no single characters,
        # no generic filler, no pure punctuation/numbers.
        if len(text) < 2:
            return None
        if _key(text) in _GENERIC_TEMP:
            return None
        if not re.search(r"[0-9A-Za-z\u4e00-\u9fff]", text):
            return None
        if re.fullmatch(r"\d+(?:\.\d+)?", text):
            return None
    return text


def ensure_keyword_state(state: dict) -> dict:
    if not isinstance(state.get(PERMANENT_KEY), list):
        state[PERMANENT_KEY] = []
    if not isinstance(state.get(TEMP_KEY), list):
        state[TEMP_KEY] = []
    if not isinstance(state.get(RECENT_HITS_KEY), list):
        state[RECENT_HITS_KEY] = []
    return state


def _split_words(raw: str) -> list[str]:
    return [
        part.strip()
        for part in re.split(r"[,;\n\r，；、]+", raw or "")
        if part.strip()
    ]


def _file_permanent_words() -> list[str]:
    path = os.environ.get("QQ_BRIDGE_KEYWORDS_FILE", "").strip()
    if not path:
        return []
    try:
        with open(os.path.expanduser(path), "r", encoding="utf-8") as fh:
            raw = fh.read()
    except OSError:
        return []
    try:
        data = json.loads(raw)
    except ValueError:
        return _split_words(raw)
    if isinstance(data, dict):
        words = data.get("permanent") or data.get("keywords") or []
    elif isinstance(data, list):
        words = data
    else:
        words = []
    return [str(word) for word in words if str(word).strip()]


def permanent_keywords(state: dict | None = None,
                       bot_names: Iterable[str] = ()) -> list[str]:
    """This bot's permanent layer, de-duplicated, order-stable."""
    names = [str(name).strip() for name in bot_names if str(name).strip()]
    words: list[str] = []
    words.extend(names)
    if "小平安" in names:
        words.extend(XIAOPINGAN_PERMANENT)
    words.extend(_split_words(
        os.environ.get("QQ_BRIDGE_KEYWORDS_PERMANENT", "")))
    words.extend(_file_permanent_words())
    if isinstance(state, dict):
        stored = state.get(PERMANENT_KEY)
        if isinstance(stored, list):
            words.extend(str(word) for word in stored)
    seen: set[str] = set()
    result: list[str] = []
    for word in words:
        valid = validate_keyword(word)
        if valid is None:
            continue
        key = _key(valid)
        if key in seen:
            continue
        seen.add(key)
        result.append(valid)
    return result


def add_permanent_keywords(state: dict, words: Iterable[str]) -> dict:
    """Manually add permanent words to this bot's state."""
    ensure_keyword_state(state)
    existing = {_key(word) for word in permanent_keywords(state)}
    added, rejected = [], []
    for raw in words:
        valid = validate_keyword(raw)
        if valid is None:
            rejected.append(str(raw))
            continue
        if _key(valid) in existing:
            continue
        state[PERMANENT_KEY].append(valid)
        existing.add(_key(valid))
        added.append(valid)
    return {"added": added, "rejected": rejected,
            "permanent": permanent_keywords(state)}


def _temp_rows(state: dict) -> list[dict]:
    ensure_keyword_state(state)
    rows = [row for row in state[TEMP_KEY] if isinstance(row, dict)]
    state[TEMP_KEY] = rows
    return rows


def prune_temp_keywords(state: dict, *, now: float | None = None) -> list[str]:
    """Delete expired temporary words. Returns removed words."""
    now = _now(now)
    rows = _temp_rows(state)
    kept, removed = [], []
    for row in rows:
        expires = row.get("expires_at")
        if isinstance(expires, (int, float)) and expires <= now:
            removed.append(str(row.get("keyword") or ""))
        else:
            kept.append(row)
    state[TEMP_KEY] = kept
    return [word for word in removed if word]


def _evict_temp_overflow(state: dict) -> list[str]:
    rows = _temp_rows(state)
    capacity = temp_capacity()
    removed: list[str] = []
    while len(rows) > capacity:
        # Evict lowest weight, then fewest hits, then oldest.
        victim = min(rows, key=lambda row: (
            float(row.get("weight") or 0),
            int(row.get("hits") or 0),
            float(row.get("created_at") or 0),
        ))
        rows.remove(victim)
        removed.append(str(victim.get("keyword") or ""))
    state[TEMP_KEY] = rows
    return [word for word in removed if word]


def add_temp_keywords(state: dict, words: Iterable[str], *,
                      source: str = "agent",
                      now: float | None = None,
                      bot_names: Iterable[str] = ()) -> dict:
    """Self-expand the temporary layer (never touches permanent).

    A word already permanent is skipped.  Re-adding an existing
    temporary word refreshes its source/weight but does NOT extend
    its life — only a headless hit adds 48 hours.
    """
    now = _now(now)
    ensure_keyword_state(state)
    prune_temp_keywords(state, now=now)
    permanent = {_key(word) for word in permanent_keywords(
        state, bot_names=bot_names)}
    rows = _temp_rows(state)
    by_key = {_key(str(row.get("keyword") or "")): row for row in rows}
    added, updated, rejected = [], [], []
    for raw in words:
        valid = validate_keyword(raw, temporary=True)
        if valid is None:
            rejected.append(str(raw))
            continue
        key = _key(valid)
        if key in permanent:
            continue
        row = by_key.get(key)
        if row is not None:
            row["source"] = str(source or row.get("source") or "agent")[:80]
            row["updated_at"] = now
            row["weight"] = min(50.0, float(row.get("weight") or 10) + 1)
            updated.append(valid)
            continue
        row = {
            "keyword": valid,
            "source": str(source or "agent")[:80],
            "created_at": now,
            "updated_at": now,
            "last_hit_at": now,
            "expires_at": now + temp_ttl_seconds(),
            "hits": 0,
            "relevant_hits": 0,
            "irrelevant_count": 0,
            "weight": 10.0,
        }
        rows.append(row)
        by_key[key] = row
        added.append(valid)
    state[TEMP_KEY] = rows
    evicted = _evict_temp_overflow(state)
    return {"added": added, "updated": updated,
            "rejected": rejected, "evicted": evicted}


def match_keywords(state: dict | None, text: str, *,
                   bot_names: Iterable[str] = (),
                   now: float | None = None) -> list[dict]:
    """Keyword hits in ``text`` (permanent first, then temp weight).

    Pure matching: this does not record hits or extend life.  The
    caller records only when the message is genuinely headless.
    Expired temporary rows never match.
    """
    now = _now(now)
    haystack = str(text or "")
    if not haystack.strip():
        return []
    low = haystack.casefold()
    hits: list[dict] = []
    seen: set[str] = set()
    for word in permanent_keywords(state, bot_names=bot_names):
        if word.casefold() in low and _key(word) not in seen:
            seen.add(_key(word))
            hits.append({"keyword": word, "layer": "permanent",
                         "weight": 100.0})
    if isinstance(state, dict):
        rows = []
        for row in state.get(TEMP_KEY) or []:
            if not isinstance(row, dict):
                continue
            expires = row.get("expires_at")
            if isinstance(expires, (int, float)) and expires <= now:
                continue
            rows.append(row)
        rows.sort(key=lambda row: -float(row.get("weight") or 0))
        for row in rows:
            word = str(row.get("keyword") or "")
            if not word or _key(word) in seen:
                continue
            if word.casefold() in low:
                seen.add(_key(word))
                hits.append({
                    "keyword": word,
                    "layer": "temp",
                    "weight": float(row.get("weight") or 10),
                    "source": str(row.get("source") or ""),
                    "expires_at": row.get("expires_at"),
                })
    return hits


def record_headless_hits(state: dict, hits: Iterable[dict], *,
                         now: float | None = None,
                         chat_id: str = "",
                         sender_name: str = "") -> list[dict]:
    """Record a headless message's hits and extend temp life +48h.

    Only call this for a message with no @ and no bot name.  Each
    temporary hit adds exactly ``TEMP_HIT_EXTENSION_SECONDS`` to
    its ``expires_at``; permanent hits are only logged as recent.
    """
    now = _now(now)
    ensure_keyword_state(state)
    prune_temp_keywords(state, now=now)
    rows = {_key(str(row.get("keyword") or "")): row
            for row in _temp_rows(state)}
    recorded: list[dict] = []
    for hit in hits or []:
        if not isinstance(hit, dict):
            continue
        word = str(hit.get("keyword") or "")
        layer = str(hit.get("layer") or "")
        if not word:
            continue
        entry = {"keyword": word, "layer": layer, "at": now,
                 "chat_id": str(chat_id or ""),
                 "sender_name": str(sender_name or "")}
        if layer == "temp":
            row = rows.get(_key(word))
            if row is None:
                continue
            row["hits"] = int(row.get("hits") or 0) + 1
            row["last_hit_at"] = now
            row["updated_at"] = now
            expires = row.get("expires_at")
            base = float(expires) if isinstance(
                expires, (int, float)) else now + temp_ttl_seconds()
            row["expires_at"] = base + temp_hit_extension_seconds()
            entry["expires_at"] = row["expires_at"]
            entry["hits"] = row["hits"]
        recorded.append(entry)
        state[RECENT_HITS_KEY].append(entry)
    state[RECENT_HITS_KEY] = state[RECENT_HITS_KEY][-RECENT_HITS_CAP:]
    return recorded


def keyword_feedback(state: dict, words: Iterable[str], *,
                     relevant: bool,
                     now: float | None = None) -> dict:
    """Agent judgment feedback for temporary words.

    Relevant: weight up, irrelevant streak reset (life is extended
    only by the headless hit itself, already recorded).  Irrelevant:
    weight down; at the threshold the word is removed.
    """
    now = _now(now)
    ensure_keyword_state(state)
    prune_temp_keywords(state, now=now)
    rows = _temp_rows(state)
    by_key = {_key(str(row.get("keyword") or "")): row for row in rows}
    changed, removed = [], []
    for raw in words:
        row = by_key.get(_key(str(raw or "")))
        if row is None:
            continue
        if relevant:
            row["relevant_hits"] = int(row.get("relevant_hits") or 0) + 1
            row["irrelevant_count"] = 0
            row["weight"] = min(50.0, float(row.get("weight") or 10) + 2)
            row["updated_at"] = now
            changed.append(str(row.get("keyword")))
        else:
            row["irrelevant_count"] = int(
                row.get("irrelevant_count") or 0) + 1
            row["weight"] = max(0.0, float(row.get("weight") or 10) - 3)
            row["updated_at"] = now
            if row["irrelevant_count"] >= IRRELEVANT_REMOVE_THRESHOLD:
                rows.remove(row)
                removed.append(str(row.get("keyword")))
            else:
                changed.append(str(row.get("keyword")))
    state[TEMP_KEY] = rows
    return {"changed": changed, "removed": removed}


_QUOTED_RE = re.compile(
    r"「([^」]{2,40})」|『([^』]{2,40})』|《([^》]{2,40})》"
    r"|“([^”]{2,40})”|\"([^\"]{2,40})\"|'([^']{2,40})'")
_VERSION_RE = re.compile(r"\bv?\d+\.\d+(?:\.\d+)?\b", re.IGNORECASE)
_TECH_TOKEN_RE = re.compile(
    r"\b(?:[A-Z]{2,}[A-Za-z0-9_-]*|[A-Za-z]+(?:[A-Z][a-z]+)+"
    r"|[a-z]+(?:[-_][a-z0-9]+)+)\b")
_SUFFIX_PHRASE_RE = re.compile(
    r"([\u4e00-\u9fffA-Za-z0-9]{2,10}?(?:模块|功能|系统|平台|服务|"
    r"网关|队列|画布|项目|任务|故障|版本|接口|协议))")


def extract_temp_candidates(text: str, *, limit: int = 12) -> list[str]:
    """Candidate temporary words from a reply / conversation text.

    Deliberately narrow: quoted phrases, version numbers, technical
    tokens, team names and ``X模块/功能/系统…`` phrases.  Generic
    filler and credential-shaped strings are filtered by
    :func:`validate_keyword`.
    """
    source = str(text or "")
    candidates: list[str] = []

    def offer(word):
        valid = validate_keyword(word, temporary=True)
        if valid and _key(valid) not in {_key(c) for c in candidates}:
            candidates.append(valid)

    for match in _QUOTED_RE.finditer(source):
        offer(next(group for group in match.groups() if group))
    for match in _VERSION_RE.finditer(source):
        offer(match.group(0))
    for name in _TEAM_NAMES:
        if name in source:
            offer(name)
    for match in _TECH_TOKEN_RE.finditer(source):
        offer(match.group(0))
    for match in _SUFFIX_PHRASE_RE.finditer(source):
        offer(match.group(1))
    return candidates[:max(0, limit)]


def learn_from_text(state: dict, text: str, *,
                    source: str = "reply",
                    now: float | None = None,
                    bot_names: Iterable[str] = ()) -> dict:
    """Self-expand temporary keywords from a handled conversation."""
    return add_temp_keywords(
        state, extract_temp_candidates(text), source=source,
        now=now, bot_names=bot_names)


def keyword_summary(state: dict | None, *,
                    bot_names: Iterable[str] = (),
                    now: float | None = None,
                    prune: bool = False) -> dict:
    """Counts + temp rows with remaining life, for /keywords + API."""
    now = _now(now)
    if isinstance(state, dict) and prune:
        prune_temp_keywords(state, now=now)
    permanent = permanent_keywords(state, bot_names=bot_names)
    temp_rows = []
    if isinstance(state, dict):
        for row in state.get(TEMP_KEY) or []:
            if not isinstance(row, dict):
                continue
            expires = row.get("expires_at")
            remaining = (
                float(expires) - now
                if isinstance(expires, (int, float)) else None)
            if remaining is not None and remaining <= 0:
                continue
            temp_rows.append({
                "keyword": str(row.get("keyword") or ""),
                "source": str(row.get("source") or ""),
                "created_at": row.get("created_at"),
                "last_hit_at": row.get("last_hit_at"),
                "expires_at": expires,
                "remaining_seconds": (
                    round(remaining) if remaining is not None else None),
                "remaining_days": (
                    round(remaining / 86400, 2)
                    if remaining is not None else None),
                "hits": int(row.get("hits") or 0),
                "relevant_hits": int(row.get("relevant_hits") or 0),
                "irrelevant_count": int(
                    row.get("irrelevant_count") or 0),
                "weight": float(row.get("weight") or 10),
            })
    temp_rows.sort(key=lambda row: (
        row["remaining_seconds"] is None,
        row["remaining_seconds"] or 0))
    recent = []
    if isinstance(state, dict):
        recent = [
            dict(row) for row in (state.get(RECENT_HITS_KEY) or [])
            if isinstance(row, dict)
        ][-10:]
    return {
        "permanent_count": len(permanent),
        "permanent": permanent,
        "temp_count": len(temp_rows),
        "temp": temp_rows,
        "recent_hits": recent,
    }


def _remaining_text(seconds) -> str:
    if seconds is None:
        return "剩余未知"
    seconds = max(0, int(seconds))
    days, rem = divmod(seconds, 86400)
    hours = rem // 3600
    if days:
        return f"剩余 {days} 天 {hours} 小时"
    if hours:
        return f"剩余 {hours} 小时"
    return f"剩余 {max(1, seconds // 60)} 分钟"


def keyword_status_text(state: dict | None, *,
                        bot_names: Iterable[str] = (),
                        now: float | None = None,
                        max_temp: int = 20) -> str:
    summary = keyword_summary(
        state, bot_names=bot_names, now=now, prune=True)
    lines = [
        "关键词库：永驻 {permanent_count} 个，临时 {temp_count} 个"
        "（初始 7 天，无头命中每次 +48 小时）".format(**summary),
    ]
    if summary["temp"]:
        lines.append("临时词（按剩余时长）：")
        for row in summary["temp"][:max_temp]:
            lines.append(
                "- {keyword}（{remaining}，命中 {hits}，权重 {weight:g}，"
                "来源 {source}）".format(
                    remaining=_remaining_text(row["remaining_seconds"]),
                    **row))
        if len(summary["temp"]) > max_temp:
            lines.append(
                f"…另有 {len(summary['temp']) - max_temp} 个未列出")
    else:
        lines.append("临时词：暂无（回复后自拓展，或 --keyword-add-temp）")
    if summary["recent_hits"]:
        recent = "、".join(
            f"{row.get('keyword')}({row.get('layer')})"
            for row in summary["recent_hits"][-5:])
        lines.append(f"最近命中：{recent}")
    return "\n".join(lines)
