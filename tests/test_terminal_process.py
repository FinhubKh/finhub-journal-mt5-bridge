from workers.terminal_process import (
    cmdline_refers_to_exe,
    normalize_exe_path,
    parse_pid_cmdline_table,
    parse_wmic_csv_pids,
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
