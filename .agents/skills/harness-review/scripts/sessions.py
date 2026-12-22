#!/usr/bin/env python3
"""Print where agent time went, from the session logs of this project on this machine, as Markdown.

Reads the JSON Lines logs that Claude Code keeps per project (one file per session, and
`<session>/subagents/*.jsonl`). Read-only. It prints counts and hours and no message text, so the
output can go into the log. The session logs are private: never copy from them into the repository.

  sessions.py <project log directory> [--since 2026-12-05] [--messages <file outside the repository>]

`--messages` writes what the user typed, with times, to a local file to read for corrections,
restated rules and questions that stopped work.

A tool call's time is its result's timestamp minus its request's. A call of a minute or more to a
shell is almost always a wait for a build, a cluster or a check. Kinds of agent are guessed from the
description, so they point at what to read. Python standard library only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

SHELL = ("Bash", "PowerShell", "Monitor")
AGENT = ("Agent", "Task")
KINDS = [("second attempt, rerun or completion", r"rerun|re-?test|second|repeat|complet|resume|take.?over|attempt two"),
         ("first check", r"^check |^test |first attempt|verify|evidence|live "),
         ("fix", r"fix|close |strip|answer |keep |give |let |stop |refuse|mask")]
NOISE = ("<task-notification", "<system-reminder", "<command-", "<local-command", "Caveat:", "This session is being continued")
UTC = dt.timezone.utc


def when(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00"))


def rows(path: Path):
    with path.open(encoding="utf-8", errors="replace") as lines:
        for line in lines:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("timestamp"):
                yield when(row["timestamp"]), row


def kind(description: str) -> str:
    return next((name for name, pattern in KINDS if re.search(pattern, description.lower())), "other")


def spread(values: list[float]) -> str:
    ordered = sorted(values)
    return (f"{len(ordered)} calls, median {statistics.median(ordered) / 60:.0f} min, "
            f"p90 {ordered[int(len(ordered) * 0.9)] / 60:.0f} min, {sum(ordered) / 3600:.0f} h")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("project", type=Path)
    parser.add_argument("--since", default="1970-01-01")
    parser.add_argument("--messages", type=Path)
    args = parser.parse_args()
    start = when(args.since).replace(tzinfo=UTC)

    active = Counter()                     # (who, day) -> seconds between log lines less than 30 min apart
    waited = Counter()                     # (who, day) -> seconds inside shell calls of a minute or more
    agents: dict[tuple, list[float]] = defaultdict(list)
    interrupts = compactions = sessions = 0
    typed = []
    groups = (("orchestrator", sorted(args.project.glob("*.jsonl"))), ("subagent", sorted(args.project.glob("*/subagents/*.jsonl"))))
    for who, paths in groups:
        for path in paths:
            pending, previous, seen = {}, None, False
            for moment, row in rows(path):
                if moment < start:
                    continue
                seen = True
                day = moment.strftime("%m-%d")
                if previous and (moment - previous).total_seconds() < 1800:
                    active[who, day] += (moment - previous).total_seconds()
                previous = moment
                content = (row.get("message") or {}).get("content")
                parts = content if isinstance(content, list) else []
                for part in parts:
                    if not isinstance(part, dict):
                        continue
                    if part.get("type") == "tool_use":
                        pending[part["id"]] = (moment, part.get("name"), part.get("input") or {})
                    elif part.get("type") == "tool_result" and part.get("tool_use_id") in pending:
                        began, name, given = pending.pop(part["tool_use_id"])
                        seconds = (moment - began).total_seconds()
                        if name in SHELL and seconds >= 60:
                            waited[who, day] += seconds
                        if name in AGENT and seconds >= 60 and not given.get("run_in_background"):
                            agents[given.get("model") or "default", kind(given.get("description") or "")].append(seconds)
                if row.get("type") != "user" or who != "orchestrator":
                    continue
                if any(isinstance(p, dict) and p.get("type") == "tool_result" for p in parts):
                    continue
                text = content if isinstance(content, str) else "\n".join(p.get("text", "") for p in parts if isinstance(p, dict))
                text = re.sub(r"<system-reminder>.*?</system-reminder>", "", text, flags=re.S).strip()
                if "[Request interrupted by user" in text:
                    interrupts += 1
                elif text.startswith("This session is being continued"):
                    compactions += 1
                elif text and not row.get("isMeta") and not text.startswith(NOISE):
                    typed.append((moment, path.stem[:8], text))
            sessions += seen and who == "orchestrator"

    print("# Agent time from the session logs\n")
    print(f"{sessions} sessions, {sum(len(p) for _, p in groups[1:])} subagent logs. "
          f"The user typed {len(typed)} messages and interrupted {interrupts} times. {compactions} context compactions in the main threads.\n")
    print("| Day | Orchestrator h | Subagent h | Subagent h inside shell calls of a minute or more | Share |\n| --- | --- | --- | --- | --- |")
    days = sorted({day for _, day in active})
    for day in days + ["all"]:
        pick = (lambda counter, who: sum(v for (w, d), v in counter.items() if w == who and day in (d, "all")) / 3600)
        sub, wait = pick(active, "subagent"), pick(waited, "subagent")
        print(f"| {day} | {pick(active, 'orchestrator'):.0f} | {sub:.0f} | {wait:.0f} | {100 * wait / sub:.0f}% |" if sub
              else f"| {day} | {pick(active, 'orchestrator'):.0f} | 0 | 0 | |")
    print("\n| Model | Kind of agent (from its description) | Foreground calls of a minute or more |\n| --- | --- | --- |")
    for (model, name), seconds in sorted(agents.items(), key=lambda kv: -sum(kv[1])):
        print(f"| {model} | {name} | {spread(seconds)} |")
    if args.messages:
        with args.messages.open("w", encoding="utf-8") as out:
            for moment, session, text in sorted(typed):
                out.write(f"\n### {moment:%m-%d %H:%M} {session}\n{text[:1500]}\n")
        print(f"\nThe user's messages are in {args.messages} (private, not for the repository).")


if __name__ == "__main__":
    main()
