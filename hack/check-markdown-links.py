# Copyright 2026 flytiger.
# SPDX-License-Identifier: Apache-2.0
"""Check local link targets in all Markdown files shipped by Git."""
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import unquote, urlsplit

files = subprocess.check_output(["git", "ls-files", "-z", "--", "*.md"])
errors = []
for name in files.split(b"\0"):
    if not name:
        continue
    source = Path(os.fsdecode(name))
    for line_number, line in enumerate(source.read_text().splitlines(), 1):
        for match in re.finditer(r'\]\((?:<([^>]+)>|([^\s)]+))(?:\s+"[^"]*")?\)', line):
            url = urlsplit(match.group(1) or match.group(2))
            if url.scheme or url.netloc or not url.path:
                continue
            if not (source.parent / unquote(url.path)).exists():
                errors.append(f"{source}:{line_number}: missing {url.path}")
if errors:
    raise SystemExit("\n".join(errors))
