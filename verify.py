"""Content-level delivery verification.

Used twice:
  * by the bot at the end of every job (`bot_ui.run_job`), so a finished job
    says by itself whether anything is missing, reordered or duplicated;
  * by `verify_delivery.py` / `syncmirror verify` to re-check an old job.

A post is identified by what it carries, not by its message id (ids differ
between the source, the bot DM and the destination): the document/photo id for
media, the full text for text posts. Re-forwarded copies keep the same
document id, so duplicates are detected exactly.
"""

from __future__ import annotations

from collections import Counter


def caption(m) -> str:
    return (m.raw_text or "").replace("\n", " ").strip()


def kind(m) -> str:
    return type(m.media).__name__ if m.media is not None else "text"


def size(m) -> int:
    return getattr(getattr(m, "file", None), "size", 0) or 0


def deliverable(m) -> bool:
    """Service messages (pins/joins) and empty posts carry nothing to copy."""
    return (not getattr(m, "action", None)
            and (m.media is not None or (m.raw_text or "").strip()))


def fingerprint(m):
    text = (m.raw_text or "").strip()
    if m.media is None:
        return ("text", text)
    doc = getattr(m, "document", None)
    if doc is not None:
        return ("doc", getattr(doc, "id", None), size(m))
    photo = getattr(m, "photo", None)
    if photo is not None:
        return ("photo", getattr(photo, "id", None), size(m))
    return ("media", kind(m), size(m), text[:80])


def describe(m) -> str:
    return f"id={m.id} {kind(m)} {size(m)} · {caption(m)[:58]}"


def align(src: list, dst: list) -> dict:
    """Match the source posts, in order, against the destination posts.

    Every source post must be found once, in sequence. Whatever destination
    post is left over and carries a known source fingerprint is a surplus
    copy; anything else (a reply from the other person, an older post) is
    ignored as foreign.
    """
    src_fp = [fingerprint(m) for m in src]
    dst_fp = [fingerprint(m) for m in dst]
    src_count = Counter(src_fp)

    pos, matched, missing = 0, [], []
    for i, fp in enumerate(src_fp):
        while pos < len(dst_fp) and dst_fp[pos] != fp:
            pos += 1
        if pos == len(dst_fp):
            missing = list(range(i, len(src_fp)))
            break
        matched.append((i, pos))
        pos += 1

    used = {j for _, j in matched}
    known = set(src_count)
    surplus = [j for j in range(len(dst_fp))
               if j not in used and dst_fp[j] in known]
    foreign = [j for j in range(len(dst_fp))
               if j not in used and dst_fp[j] not in known]
    return {
        "matched": matched,
        "missing": missing,
        "surplus": surplus,
        "foreign": foreign,
        "order_ok": not missing,
        "src_count": len(src),
        "dst_count": len(dst),
    }
