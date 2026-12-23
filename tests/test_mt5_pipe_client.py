"""Login and terminal-switch behaviour of the MT5 pipe client, without Windows."""

import threading
from types import SimpleNamespace

import pytest

import workers.mt5_pipe_client as pc
from workers.mt5_pipe_client import MetaTrader5PipeAdapter, Mt5PipeClient

PATH_A = r"C:\mt5\a\terminal64.exe"
PATH_B = r"C:\mt5\b\terminal64.exe"


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    slept = []
    orig_sleep = pc.time.sleep
    main_tid = threading.get_ident()

    def _sleep(s):
        if threading.get_ident() == main_tid:
            slept.append(s)
        else:
            orig_sleep(s)

    monkeypatch.setattr(pc.time, "sleep", _sleep)
    return slept


def _info(login, server="Broker-Live", company="Broker Ltd"):
    return SimpleNamespace(login=login, server=server, company=company)


class FakeTerminal(Mt5PipeClient):
    """Mt5PipeClient with the Windows calls replaced by a scripted terminal."""

    def __init__(self, *, running, accounts, connect_results=(True,)):
        super().__init__()
        self.running = running
        self.accounts = list(accounts)  # account_info answers, last one repeats
        self.connect_results = list(connect_results)
        self.starts = []
        self.kills = []
        self.connect_timeouts = []

    def _start_terminal(self, path, *, portable, login=None, password=None, server=None, restart=False):
        self.starts.append({"path": path, "login": login, "restart": restart})
        if self.running and not restart:
            return False
        self.running = True
        return True

    def _kill_terminals(self, terminal_path=None):
        self.kills.append(terminal_path or self._path)
        self.running = False

    def _connect_and_init(self, path, timeout):
        self.pipe_timeout = timeout
        self.connect_timeouts.append(timeout)
        ok = (
            self.connect_results.pop(0)
            if len(self.connect_results) > 1
            else self.connect_results[0]
        )
        if not ok:
            self._set_error(-10005, "IPC timeout")
        return ok

    def account_info(self):
        return self.accounts.pop(0) if len(self.accounts) > 1 else self.accounts[0]

    def terminal_connected(self):
        return True


def test_running_terminal_on_the_account_is_reused_without_restart(no_sleep):
    t = FakeTerminal(running=True, accounts=[_info(111)])
    assert t.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert [s["restart"] for s in t.starts] == [False]
    assert t.launched is False
    assert no_sleep == []


def test_running_terminal_on_another_account_restarts_and_waits_for_login(no_sleep):
    # Before the relaunch it is on 999; after it, the login shows up on the 3rd poll.
    t = FakeTerminal(running=True, accounts=[_info(999), _info(0), _info(0), _info(111)])
    assert t.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert [s["restart"] for s in t.starts] == [False, True]
    assert t.starts[1]["login"] == 111
    assert t.launched is True
    assert t.pipe_timeout >= pc.LAUNCH_PIPE_TIMEOUT_MS
    # Short polls, no fixed multi-second waits.
    assert no_sleep == [pc.LOGIN_POLL_S, pc.LOGIN_POLL_S]


def test_fresh_launch_waits_for_its_own_login_instead_of_relaunching():
    t = FakeTerminal(running=False, accounts=[_info(0), _info(0), _info(111)])
    assert t.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert [s["restart"] for s in t.starts] == [False]
    assert t.launched is True


def test_login_that_never_arrives_fails_with_the_terminal_login(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(pc.time, "time", lambda: clock[0])
    monkeypatch.setattr(pc.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    t = FakeTerminal(running=False, accounts=[_info(0)])
    assert not t.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert t.last_error()[0] == -6
    assert "wanted=111" in t.last_error()[1]
    assert clock[0] == pytest.approx(pc.LOGIN_WAIT_S, abs=pc.LOGIN_POLL_S)


def test_wrong_server_counts_as_not_logged_in():
    t = FakeTerminal(running=False, accounts=[_info(111, server="Other-Live")])
    t_ok = t._account_matches(t.account_info(), 111, "Broker-Live")
    assert t_ok is False


def test_running_terminal_with_dead_ipc_restarts_and_recovers(no_sleep):
    """Regression: a running terminal with 'IPC dispatcher not started' must restart itself."""
    t = FakeTerminal(running=True, accounts=[_info(111)], connect_results=[False, True])
    assert t.initialize(PATH_A, 111, "pw", "Broker-Live", timeout=120000)
    assert t.connect_timeouts[0] == pc.EXISTING_PIPE_TIMEOUT_MS
    assert t.connect_timeouts[1] >= pc.LAUNCH_PIPE_TIMEOUT_MS
    assert [s["restart"] for s in t.starts] == [False, True]
    assert t.launched is True
    assert t.kills == []


def test_fresh_launch_with_dead_ipc_kills_broken_terminal(no_sleep):
    t = FakeTerminal(running=False, accounts=[_info(111)], connect_results=[False])
    assert not t.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert t.last_error()[0] == -10005
    assert t.kills == [PATH_A]


def test_relaunch_with_dead_ipc_kills_broken_terminal(no_sleep):
    t = FakeTerminal(running=True, accounts=[_info(111)], connect_results=[False, False])
    assert not t.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert [s["restart"] for s in t.starts] == [False, True]
    assert t.last_error()[0] == -10005
    assert t.kills == [PATH_A]


class FakeClient:
    def __init__(self, deal_counts=(3,)):
        self.calls = []
        self.launched = False
        self.deal_counts = list(deal_counts)

    def initialize(self, path, login, password, server, timeout, portable):
        self.calls.append(("initialize", path, login))
        return True

    def login(self, login, password, server):
        self.calls.append(("login", login))
        self.launched = True
        return True

    def history_deals_get(self, date_from, date_to):
        n = self.deal_counts.pop(0) if len(self.deal_counts) > 1 else self.deal_counts[0]
        return [
            SimpleNamespace(ticket=i + 1, type=0, entry=0, order=i + 1, position_id=i + 1)
            for i in range(n)
        ]

    def last_error(self):
        return (0, "Success")

    def _scrub_login_ini(self, path):
        pass

    def shutdown(self):
        self.calls.append(("shutdown",))


def test_job_for_another_terminal_connects_there_not_to_the_last_one():
    client = FakeClient()
    mt5 = MetaTrader5PipeAdapter(client)
    assert mt5.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert mt5.initialize(PATH_B, 222, "pw", "Other-Live")
    assert ("login", 222) not in client.calls
    assert client.calls[-1] == ("initialize", PATH_B, 222)


def test_account_switch_on_the_same_terminal_logs_in_there():
    client = FakeClient()
    mt5 = MetaTrader5PipeAdapter(client)
    assert mt5.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert mt5.initialize(PATH_A, 222, "pw", "Broker-Live")
    assert client.calls[-1] == ("login", 222)


def _history(mt5):
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)
    return mt5.history_deals(now - timedelta(days=1), now)


@pytest.fixture
def map_all(monkeypatch):
    import workers.mt5_adapter as ad

    monkeypatch.setattr(ad, "keep_history_deal", lambda entry, deal_type: True)
    monkeypatch.setattr(ad, "map_history_deal", lambda d: {"ticket": d.ticket})


def test_warm_terminal_history_is_read_once(map_all, no_sleep):
    client = FakeClient(deal_counts=(3, 9))
    mt5 = MetaTrader5PipeAdapter(client)
    mt5.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert len(_history(mt5)) == 3
    assert no_sleep == []


def test_history_after_a_fresh_login_is_reread_until_it_stops_growing(map_all, no_sleep):
    client = FakeClient(deal_counts=(2, 5, 5))
    mt5 = MetaTrader5PipeAdapter(client)
    client.launched = True
    mt5.initialize(PATH_A, 111, "pw", "Broker-Live")
    assert len(_history(mt5)) == 5
    assert no_sleep == [pc.HISTORY_SETTLE_PAUSE_S, pc.HISTORY_SETTLE_PAUSE_S]
    # Only the first read after the login settles.
    assert len(_history(mt5)) == 5
    assert len(no_sleep) == 2


def test_full_history_settle_waits_past_stale_cache_until_balance_matches(map_all, no_sleep):
    from datetime import datetime, timedelta, timezone

    # Simulates MT5 returning stale local cache twice ([2, 2], sum=200) while balance=250,
    # then broker finishes streaming the 3rd deal (sum=250).
    batches = [
        [SimpleNamespace(ticket=1, type=2, entry=0, order=0, position_id=0, profit=200.0, swap=0.0, commission=0.0, fee=0.0)],
        [SimpleNamespace(ticket=1, type=2, entry=0, order=0, position_id=0, profit=200.0, swap=0.0, commission=0.0, fee=0.0)],
        [
            SimpleNamespace(ticket=1, type=2, entry=0, order=0, position_id=0, profit=200.0, swap=0.0, commission=0.0, fee=0.0),
            SimpleNamespace(ticket=2, type=0, entry=1, order=2, position_id=2, profit=50.0, swap=0.0, commission=0.0, fee=0.0),
        ],
        [
            SimpleNamespace(ticket=1, type=2, entry=0, order=0, position_id=0, profit=200.0, swap=0.0, commission=0.0, fee=0.0),
            SimpleNamespace(ticket=2, type=0, entry=1, order=2, position_id=2, profit=50.0, swap=0.0, commission=0.0, fee=0.0),
        ],
    ]

    class BalanceClient(FakeClient):
        def account_info(self):
            return SimpleNamespace(login=111, balance=250.0, equity=250.0, server="Broker-Live", company="Broker")

        def history_deals_get(self, date_from, date_to):
            return list(batches.pop(0) if len(batches) > 1 else batches[0])

    # Single chunk > 365 days by patching HISTORY_CHUNK_DAYS large for test clarity
    import workers.mt5_adapter as ad
    orig_chunk = ad.HISTORY_CHUNK_DAYS
    ad.HISTORY_CHUNK_DAYS = 5000
    try:
        client = BalanceClient()
        client.launched = True
        mt5 = MetaTrader5PipeAdapter(client)
        mt5.initialize(PATH_A, 111, "pw", "Broker-Live")
        now = datetime.now(timezone.utc)
        rows = mt5.history_deals(now - timedelta(days=730), now + timedelta(days=1))
        assert [r["ticket"] for r in rows] == [1, 2]
    finally:
        ad.HISTORY_CHUNK_DAYS = orig_chunk


def test_pipe_adapter_keeps_buy_deals_with_type_zero(no_sleep):
    """Regression: DEAL_TYPE_BUY == 0 is falsy and must not turn into -1."""
    from datetime import datetime, timedelta, timezone

    class BuySellClient(FakeClient):
        def history_deals_get(self, date_from, date_to):
            return [
                SimpleNamespace(
                    ticket=10, order=100, position_id=100, entry=0, type=0,
                    symbol="XAUUSD", price=3700.0, volume=0.1, profit=0.0,
                    swap=0.0, commission=-1.0, fee=-0.5, sl=0.0, comment="",
                    time=1765000000,
                ),
                SimpleNamespace(
                    ticket=11, order=101, position_id=100, entry=1, type=1,
                    symbol="XAUUSD", price=3710.0, volume=0.1, profit=100.0,
                    swap=0.0, commission=-1.0, fee=-0.5, sl=0.0, comment="",
                    time=1765000100,
                ),
            ]

    mt5 = MetaTrader5PipeAdapter(BuySellClient())
    mt5.initialize(PATH_A, 111, "pw", "Broker-Live")
    now = datetime.now(timezone.utc)
    rows = mt5.history_deals(now - timedelta(days=1), now)
    assert [(r["ticket"], r["type"], r["entry"], r["fee"]) for r in rows] == [
        (10, "buy", "in", -0.5),
        (11, "sell", "out", -0.5),
    ]
