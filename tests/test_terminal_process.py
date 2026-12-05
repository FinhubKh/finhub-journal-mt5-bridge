from workers.terminal_process import (
    cmdline_refers_to_exe,
    normalize_exe_path,
    parse_pid_cmdline_table,
    parse_wmic_csv_pids,
    terminal_pid_query,
    executable_paths_query,
    parse_executable_paths,
)


def test_normalize_exe_path_folds_case_and_slashes():
    assert normalize_exe_path(r"C:\Finhubkh\MT5-Slot-1\terminal64.exe") == normalize_exe_path(
        "c:/finhubkh/mt5-slot-1/terminal64.exe"
    )


def test_cmdline_matches_exact_slot_not_sibling():
    slot1 = r"C:\finhubkh\mt5-slot-1\terminal64.exe"
    slot2 = r"C:\finhubkh\mt5-slot-2\terminal64.exe"
    cmd1 = f'"{slot1}" /portable /config:C:\\finhubkh\\mt5-slot-1\\Config\\login.ini'
    assert cmdline_refers_to_exe(cmd1, slot1) is True
    assert cmdline_refers_to_exe(cmd1, slot2) is False


def test_parse_pid_cmdline_table():
    slot = r"C:\finhubkh\mt5-slot-3\terminal64.exe"
    text = (
        f"4210\t\"{slot}\" /portable\n"
        "99\tC:\\finhubkh\\mt5-slot-1\\terminal64.exe /portable\n"
        "bad\tnot a pid\n"
    )
    assert parse_pid_cmdline_table(text, slot) == [4210]


def test_parse_wmic_csv_pids():
    slot = r"C:\finhubkh\mt5-portable\terminal64.exe"
    csv = (
        "Node,CommandLine,ProcessId\n"
        f'DESKTOP,""{slot}" /portable",5522\n'
        'DESKTOP,"C:\\other\\terminal64.exe",77\n'
    )
    assert parse_wmic_csv_pids(csv, slot) == [5522]


def test_parse_pid_cmdline_table_accepts_real_powershell_output():
    # Captured on the bridge PC on 2026-12-05: a backtick-t inside a single-quoted PowerShell
    # string is NOT a tab, so the old query printed a literal "`t". With WMIC removed by the
    # 2026-12-01 Windows update there was no fallback, the lookup returned [], the account-switch
    # kill was skipped, and every sync for another account failed with "Authorization failed".
    slot = r"C:\finhubkh\mt5-portable\terminal64.exe"
    text = (
        '39544`t"C:\\Users\\bunkh\\OneDrive\\Desktop\\MT5\\MT5.1\\MetaTrader 5\\terminal64.exe" /skipupdate:A45\n'
        "14808`tC:\\finhubkh\\mt5-portable\\terminal64.exe /portable /config:C:\\finhubkh\\mt5-portable\\Config\\finhub_bridge_login.ini\n"
    )
    assert parse_pid_cmdline_table(text, slot) == [14808]


def test_terminal_pid_query_emits_a_real_tab():
    # The separator must be built with [char]9; a backtick escape only works in double quotes.
    query = terminal_pid_query()
    assert "[char]9" in query
    assert "`t" not in query
    assert "terminal64.exe" in query


def test_executable_paths_query_and_parse():
    query = executable_paths_query("terminal.exe")
    assert "Name = 'terminal.exe'" in query and "ExecutablePath" in query and "wmic" not in query.lower()
    out = "C:\\finhubkh\\mt4-a\\terminal.exe\r\n\r\nC:\\Program Files\\MT4\\terminal.exe\r\n"
    assert parse_executable_paths(out) == [r"C:\finhubkh\mt4-a\terminal.exe", r"C:\Program Files\MT4\terminal.exe"]
