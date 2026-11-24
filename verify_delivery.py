#!/usr/bin/env python3
"""Check that a mirrored range really landed in the destination, in order.

    ./verify_delivery.py --source Detectiv_Conan_AR_DUB --start 3 --end 1469 \
                         --target @Natnael_Tigistu

    # also remove copies that the destination got twice (re-runs, old bugs)
    ./verify_delivery.py --source ... --start 3 --end 1469 --target ... \
                         --delete-duplicates

The bot runs the same check automatically at the end of every job; this
command is for re-checking an old job.

How the check works
-------------------
* the source range is read and each message gets a content fingerprint
  (document/photo id + size for media, full text for text messages);
* the destination is read from the source's first date onwards;
* the source fingerprints must appear in the destination as an in-order
  subsequence — that proves nothing is missing and nothing is reordered;
* destination messages left over after that alignment are surplus copies:
  they are only reported, and only deleted with --delete-duplicates, and only
  when the whole range matched (never partly verify then delete).

Nothing is posted anywhere; deletions are silent (they never show up in the
chat as a new message) and are the only write this tool can do.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import sys
from types import SimpleNamespace

import mirror
import verify

try:
    from telethon import utils
except ModuleNotFoundError:  # pragma: no cover
    sys.exit("Missing dependency. Run: ./.venv/bin/pip install -r requirements.txt")


async def read_destination(client, target, since: dt.datetime) -> list:
    """All posts from `since` up to now, oldest first."""
    out = []
    async for m in client.iter_messages(target):
        if m.date is not None and m.date < since:
            break
        out.append(m)
    out.reverse()
    return out


async def main_async(args) -> int:
    # read-only: the user session can see both ends (a protected source
    # included) and never posts anything
    client = await mirror.connect(SimpleNamespace(bot=False))

    parsed = mirror.parse_link(args.source)
    source = await mirror.resolve(client, parsed, False)
    target = await mirror.resolve(client, mirror.parse_link(args.target), False)

    ids = list(range(args.start, args.end + 1))
    print(f"reading source {args.start}..{args.end} "
          f"({len(ids)} ids) …", flush=True)
    got = await mirror.fetch_ids(client, source, ids)
    src = [got[i] for i in sorted(got) if verify.deliverable(got[i])]
    if not src:
        print("source range has nothing deliverable", flush=True)
        return 2

    since = args.since_dt or (src[0].date - dt.timedelta(seconds=120))
    print(f"reading destination since {since.isoformat()} …", flush=True)
    dst = [m for m in await read_destination(client, target, since)
           if verify.deliverable(m)]

    res = verify.align(src, dst)

    print()
    print(f"source : {res['src_count']} deliverable posts")
    print(f"target : {res['dst_count']} posts in the same window")
    print("order  : " + ("OK — full range matched in order"
                         if res["order_ok"]
                         else f"BROKEN — missing from source "
                              f"#{res['missing'][0] + 1}"))
    if res["matched"]:
        si, di = res["matched"][0]
        print(f"first  : src {verify.describe(src[si])}")
        print(f"         dst {verify.describe(dst[di])}")
        si, di = res["matched"][-1]
        print(f"last   : src {verify.describe(src[si])}")
        print(f"         dst {verify.describe(dst[di])}")

    if res["missing"]:
        print(f"\nMISSING {len(res['missing'])} posts:")
        for i in res["missing"][:40]:
            print(f"   {verify.describe(src[i])}")
        if len(res["missing"]) > 40:
            print(f"   … and {len(res['missing']) - 40} more")

    print(f"\nsurplus copies in destination: {len(res['surplus'])}")
    for j in res["surplus"][:25]:
        print(f"   {verify.describe(dst[j])}")
    if len(res["surplus"]) > 25:
        print(f"   … and {len(res['surplus']) - 25} more")
    if res["foreign"]:
        print(f"posts not from this source (ignored): {len(res['foreign'])}")

    if args.delete_duplicates:
        if not res["order_ok"] or not res["surplus"]:
            print("\nrefusing to delete: range is not fully verified / "
                  "nothing surplus", flush=True)
            await client.disconnect()
            return 1
        doomed = [dst[j].id for j in res["surplus"]]
        peer = utils.get_peer_id(target)
        print(f"\ndeleting {len(doomed)} surplus copies …", flush=True)
        for i in range(0, len(doomed), 100):
            await client.delete_messages(target, doomed[i:i + 100],
                                         revoke=True)
            print(f"   deleted {min(i + 100, len(doomed))}/{len(doomed)} "
                  f"({peer})", flush=True)
        print("done", flush=True)

    ok = res["order_ok"]
    await client.disconnect()
    return 0 if ok else 1


def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Verify a mirrored range landed in the destination.")
    p.add_argument("--source", required=True,
                   help="@name, t.me link, t.me/c/… or numeric id")
    p.add_argument("--start", type=int, required=True)
    p.add_argument("--end", type=int, required=True)
    p.add_argument("--target", required=True, help="destination chat")
    p.add_argument("--since", default=None,
                   help="ISO date to start reading the destination "
                        "(default: the source's first post date)")
    p.add_argument("--delete-duplicates", action="store_true",
                   help="delete surplus copies (only after a full match)")
    args = p.parse_args(argv)
    args.since_dt = None
    if args.since:
        args.since_dt = dt.datetime.fromisoformat(args.since)
        if args.since_dt.tzinfo is None:
            args.since_dt = args.since_dt.replace(tzinfo=dt.timezone.utc)
    return args


def main() -> None:
    mirror.load_env()
    args = parse_args()
    sys.exit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
