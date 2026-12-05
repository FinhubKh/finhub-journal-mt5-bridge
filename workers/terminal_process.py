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


def terminal_pid_query(image_name: str = "terminal64.exe") -> str:
    """PowerShell that prints `pid<TAB>commandline` for every process with this image name.

    The tab is built with [char]9: a backtick-t inside a *single-quoted* PowerShell string is
    left as the two characters "`t", which is what the old query printed. That went unnoticed
    while the WMIC fallback worked; Windows removed WMIC on 2026-12-01 and account switching
    broke (the terminal was never found, so it was never restarted).
    """
    return (
        f"Get-CimInstance Win32_Process -Filter \"Name = '{image_name}'\" | "
        "ForEach-Object { [string]$_.ProcessId + [char]9 + $_.CommandLine }"
    )


def parse_pid_cmdline_table(text: str, exe_path: str) -> list[int]:
    """Parse lines of `pid<TAB>commandline` (PowerShell export).

    Also accepts a literal "`t" separator, as printed by the pre-2026-12-05 query.
    """
    pids: list[int] = []
    for raw in (text or "").splitlines():
        line = raw.strip()
        if "\t" in line:
            pid_s, cmdline = line.split("\t", 1)
        elif "`t" in line:
            pid_s, cmdline = line.split("`t", 1)
        else:
            continue
        if not cmdline_refers_to_exe(cmdline, exe_path):
            continue
        try:
            pids.append(int(pid_s.strip()))
        except ValueError:
            continue
    return pids


def executable_paths_query(image_name: str) -> str:
    """PowerShell that prints the ExecutablePath of every process with this image name, one per
    line. Replaces `wmic ... get ExecutablePath`: WMIC was removed by the 2026-12-01 Windows
    update on the bridge PC."""
    return (
        f"Get-CimInstance Win32_Process -Filter \"Name = '{image_name}'\" | "
        "ForEach-Object { $_.ExecutablePath }"
    )


def parse_executable_paths(text: str) -> list[str]:
    """Non-empty lines of executable_paths_query output."""
    return [line.strip() for line in (text or "").splitlines() if line.strip()]
