"""Path-aware MetaTrader process helpers (no Win32 imports — safe on Linux CI)."""

from __future__ import annotations

import os
import re
from pathlib import Path


def normalize_exe_path(path: str) -> str:
    """Case-fold and normalize separators for CommandLine matching on Windows.

    Always lowercases: os.path.normcase is a no-op on macOS/Linux CI, but
    Win32 CommandLine matching must stay case-insensitive everywhere.
    """
    if not path:
        return ""
    cleaned = path.strip().strip('"').strip("'")
    return os.path.normpath(cleaned.replace("/", "\\")).lower()


def cmdline_refers_to_exe(cmdline: str | None, exe_path: str) -> bool:
    """True when a Win32 CommandLine launched this exact terminal binary."""
    if not cmdline or not exe_path:
        return False
    needle = normalize_exe_path(exe_path)
    if not needle:
        return False
    hay = cmdline.replace("/", "\\").lower()
    if needle in hay:
        return True
    # Quoted paths sometimes drop the drive-relative form; also match basename+parent.
    parent = normalize_exe_path(str(Path(exe_path).parent))
    name = Path(exe_path).name.lower()
    if parent and parent in hay and name in hay:
        return True
    return False


_CSV_PID = re.compile(r"(?i)(?:^|,)(\d+)(?:$|,)")


def parse_wmic_csv_pids(csv_text: str, exe_path: str) -> list[int]:
    """Parse `wmic … get ProcessId,CommandLine /FORMAT:CSV` rows for one exe path."""
    pids: list[int] = []
    for raw in (csv_text or "").splitlines():
        line = raw.strip()
        if not line or line.lower().startswith("node,"):
            continue
        # CSV: Node,CommandLine,ProcessId  (order can vary)
        if not cmdline_refers_to_exe(line, exe_path):
            continue
        # Last integer field is usually ProcessId
        matches = re.findall(r"(?<!\d)(\d{2,})(?!\d)", line)
        if not matches:
            continue
        try:
            pids.append(int(matches[-1]))
        except ValueError:
            continue
    return pids


def parse_pid_cmdline_table(text: str, exe_path: str) -> list[int]:
    """Parse lines of `pid<TAB>commandline` (PowerShell export)."""
    pids: list[int] = []
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line or "\t" not in line:
            continue
        pid_s, cmdline = line.split("\t", 1)
        if not cmdline_refers_to_exe(cmdline, exe_path):
            continue
        try:
            pids.append(int(pid_s.strip()))
        except ValueError:
            continue
    return pids
