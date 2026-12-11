"""Login and terminal-switch behaviour of the MT5 pipe client, without Windows."""

from types import SimpleNamespace

import pytest

import workers.mt5_pipe_client as pc
from workers.mt5_pipe_client import MetaTrader5PipeAdapter, Mt5PipeClient

PATH_A = r"C:\mt5\a\terminal64.exe"
PATH_B = r"C:\mt5\b\terminal64.exe"


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    slept = []
    monkeypatch.setattr(pc.time, "sleep", lambda s: slept.append(s))
    return slept


def _info(login, server="Broker-Live", company="Broker Ltd"):
    return SimpleNamespace(login=login, server=server, company=company)


class FakeTerminal(Mt5PipeClient):
    """Mt5PipeClient with the Windows calls replaced by a scripted terminal."""

    def __init__(self, *, running, accounts):
        super().__init__()
        self.running = running
        self.accounts = list(accounts)  # account_info answers, last one repeats
        self.starts = []

    def _start_terminal(self, path, *, portable, login=None, password=None, server=None, restart=False):
        self.starts.append({"path": path, "login": login, "restart": restart})
        if self.running and not restart:
            return False
        self.running = True
        return True

    def _connect_and_init(self, path, timeout):
        self.pipe_timeout = timeout
        return True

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
