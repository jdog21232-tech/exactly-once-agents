#!/usr/bin/env python3
"""Scan the public tree for content that should not ship in this repo.

Reports file, line, and pattern kind. Never prints matched secret values.
Exit 0 when the tree is clean, 1 when any unallowlisted hit is found.
"""

from __future__ import print_function

import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALLOWLIST_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                              "scan_allowlist.txt")

SKIP_DIRS = {".git", "__pycache__", ".venv", "venv"}
TEXT_EXT = {
    ".py", ".md", ".txt", ".sed", ".yml", ".yaml", ".json", ".toml",
    ".cfg", ".ini", ".csv", ".rst", ".sh",
}
BINARY_EXT = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".pyc", ".db",
              ".db-wal", ".db-shm"}

# Pattern sources are split so this file does not itself contain the
# literals the scan is meant to catch.
PATTERNS = (
    ("local_home_path",
     re.compile("/" + "Users" + r"/[A-Za-z0-9._-]+")),
    ("local_home_path",
     re.compile("/" + "home" + r"/[A-Za-z0-9._-]+")),
    ("local_home_path",
     re.compile("/" + "root" + r"/")),
    ("local_home_path",
     re.compile(r"(^|[\s\"'`=(])" + "~" + r"/")),
    ("local_volume_path",
     re.compile("/" + "Volumes" + r"/")),
    ("windows_user_path",
     re.compile(r"[A-Za-z]:\\" + "Users" + r"\\", re.I)),
    ("mesh_vpn",
     re.compile("tail" + "scale|" + "tail" + r"net|\.ts\.net", re.I)),
    ("cgnat_address",
     re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\."
                r"\d{1,3}\.\d{1,3}\b")),
    ("private_ip",
     re.compile(r"\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}"
                r"|192\.168\.\d{1,3}\.\d{1,3}"
                r"|172\.(?:1[6-9]|2\d|3[0-1])\.\d{1,3}\.\d{1,3})\b")),
    ("internal_hostname",
     re.compile(r"(?i)\b(?!threading\.local\b)"
                r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
                r"\.(?:local|lan|internal|corp|intranet)\b")),
    ("email",
     re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")),
    ("phone",
     re.compile(r"\b(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}\b")),
    ("private_key",
     re.compile("-----BEGIN [A-Z ]*" + "PRIVATE" + " KEY-----")),
    ("aws_access_key",
     re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("github_token",
     re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github" + r"_pat_[A-Za-z0-9_]{20,})\b")),
    ("slack_token",
     re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b")),
    ("stripe_secret",
     re.compile(r"\bsk_(?:live|test)_[A-Za-z0-9]{10,}\b")),
    ("model_api_key",
     re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}\b")),
    ("generic_secret_assign",
     re.compile(r"(?i)\b(?:api[_-]?key|secret[_-]?key|access[_-]?token|"
                r"auth[_-]?token|password|passwd)\b\s*[:=]\s*['\"]?[^'\"\s]{8,}")),
    ("chat_transcript",
     re.compile(r"(?i)\b(?:chat[ ]log|chat[ ]transcript|conversation[ ]dump|"
                r"full[ ]transcript|session[ ]transcript)\b")),
)

def load_allowlist(path):
    allowed = set()
    if not os.path.isfile(path):
        return allowed
    with open(path, "r", encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split("\t")
            if len(parts) != 2:
                raise SystemExit("allowlist lines must be path<TAB>kind")
            allowed.add((parts[0].replace("\\", "/"), parts[1]))
    return allowed


def relpath(path):
    return os.path.relpath(path, ROOT).replace("\\", "/")


def iter_files():
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for name in filenames:
            yield os.path.join(dirpath, name)


def _allowed(rel, kind, value, allowed):
    if (rel, kind) not in allowed:
        return False
    # Email allowlisting is limited to the public example.com demo addresses.
    if kind == "email":
        return value.lower().endswith("@example.com")
    return True


def scan_text(path, text, allowed, hits):
    rel = relpath(path)
    for lineno, line in enumerate(text.splitlines(), 1):
        for kind, rx in PATTERNS:
            match = rx.search(line)
            if not match:
                continue
            if _allowed(rel, kind, match.group(0), allowed):
                continue
            hits.append((rel, lineno, kind))


def scan_binary_strings(path, data, allowed, hits):
    rel = relpath(path)
    # Printable runs only. Report kind, never the extracted bytes.
    for match in re.finditer(rb"[\x20-\x7e]{8,}", data):
        try:
            text = match.group(0).decode("ascii")
        except UnicodeDecodeError:
            continue
        for kind, rx in PATTERNS:
            found = rx.search(text)
            if not found:
                continue
            if _allowed(rel, kind, found.group(0), allowed):
                continue
            hits.append((rel, 0, kind))


def main():
    allowed = load_allowlist(ALLOWLIST_PATH)
    hits = []
    for path in iter_files():
        ext = os.path.splitext(path)[1].lower()
        rel = relpath(path)
        try:
            with open(path, "rb") as fh:
                data = fh.read()
        except OSError:
            hits.append((rel, 0, "unreadable"))
            continue
        if ext in BINARY_EXT or b"\0" in data[:4096]:
            scan_binary_strings(path, data, allowed, hits)
            continue
        if ext and ext not in TEXT_EXT and ext != "":
            # Unknown extension: still scan if it looks like text.
            if b"\0" in data:
                scan_binary_strings(path, data, allowed, hits)
                continue
        text = data.decode("utf-8", errors="replace")
        scan_text(path, text, allowed, hits)

    if hits:
        print("public tree scan failed:")
        for rel, lineno, kind in hits:
            if lineno:
                print("  %s:%d  %s" % (rel, lineno, kind))
            else:
                print("  %s  %s" % (rel, kind))
        print("%d hit(s)" % len(hits))
        return 1
    print("public tree scan passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
