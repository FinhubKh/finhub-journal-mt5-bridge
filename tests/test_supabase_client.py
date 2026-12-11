import json

import httpx
import pytest

from workers import supabase_client
from workers.supabase_client import (
    account_has_cashflows,
    eq_value,
    record_sync_error,
    record_sync_success,
    resolve_pnl_usd,
    sync_summary,
    trades_to_rows,
    upsert_cashflows,
    upsert_trades,
)


def test_eq_value_encodes_filter_injection_chars():
    assert eq_value("a1") == "a1"
    encoded = eq_value("x&or=(id.eq.1)")
    assert "&" not in encoded
    assert encoded.startswith("x")
    assert "%26" in encoded


def test_trades_to_rows_maps_cent_pnl():
    account = {"id": "a1", "name": "Cent", "pnl_denomination": "cent", "user_id": "u1"}
    rows = trades_to_rows(
        [
            {
                "ticket": 10,
                "symbol": "EURUSD",
                "direction": "buy",
                "entry_price": 1.1,
                "exit_price": 1.2,
                "lot_size": 0.1,
                "pnl_raw": 250,
                "pnl_usd": 250,
                "r_value": 0,
                "open_time": "2026-01-01T10:00:00Z",
                "close_time": "2026-01-01T11:00:00Z",
            }
        ],
        "u1",
        account,
        "investor_bridge",
    )
    # Cent accounts store MT5 raw amounts 1:1 (display uses ¢, no ÷100).
    assert rows[0]["pnl_usd"] == 250
    assert rows[0]["result"] == "win"
    assert rows[0]["account_id"] == "a1"
    assert rows[0]["source"] == "investor_bridge"


def test_resolve_pnl_usd_fallback():
    account = {"pnl_denomination": "usd"}
    assert resolve_pnl_usd({"pnl_usd": 12}, account) == 12.0


@pytest.fixture(autouse=True)
def _clear_account_cache():
    supabase_client._account_cache.clear()
    yield
    supabase_client._account_cache.clear()


def _rpc_missing() -> httpx.Response:
    """PostgREST answer while ingest_synced_trades is not deployed."""
    return httpx.Response(404, json={"code": "PGRST202", "message": "Could not find the function"})


_ACCOUNT = {"id": "acct-1", "user_id": "user-1", "name": "Live", "pnl_denomination": "usd"}


def _trade(ticket: int, r_value: float = 0) -> dict:
    return {
        "ticket": ticket,
        "symbol": "EURUSD",
        "direction": "buy",
        "entry_price": 1,
        "exit_price": 2,
        "lot_size": 0.1,
        "pnl_usd": 5,
        "pnl_raw": 5,
        "r_value": r_value,
        "open_time": "2026-01-01T10:00:00Z",
        "close_time": "2026-01-01T11:00:00Z",
    }


def test_upsert_trades_saves_through_ingest_rpc_in_one_call():
    seen = {"rpc": [], "trades_posts": 0, "account_gets": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/trading_accounts"):
            seen["account_gets"] += 1
            return httpx.Response(200, json=[_ACCOUNT])
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            body = json.loads(request.content.decode())
            seen["rpc"].append(body)
            return httpx.Response(200, json={"received": len(body["p_rows"]), "written": 1})
        if request.url.path.endswith("/trades"):
            seen["trades_posts"] += 1
            return httpx.Response(201)
        if request.url.path.endswith("/investor_credentials"):
            return httpx.Response(204)
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    kwargs = dict(supabase_url="https://example.supabase.co", service_key="svc", trading_account_id="acct-1")
    result = upsert_trades(client, trades=[_trade(1), _trade(2, r_value=2.0)], **kwargs)

    assert result["inserted"] == 2
    assert result["changed"] == 1
    assert seen["trades_posts"] == 0
    assert len(seen["rpc"]) == 1
    rows = seen["rpc"][0]["p_rows"]
    assert seen["rpc"][0]["p_account_id"] == "acct-1"
    assert "r_value" not in rows[0] and rows[1]["r_value"] == 2.0

    # The account lookup is cached between calls of the same sync.
    upsert_trades(client, trades=[_trade(3)], **kwargs)
    assert seen["account_gets"] == 1


def test_upsert_trades_ingest_chunks_of_1000():
    seen = {"sizes": []}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(200, json=[_ACCOUNT])
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            body = json.loads(request.content.decode())
            seen["sizes"].append(len(body["p_rows"]))
            return httpx.Response(200, json={"written": len(body["p_rows"])})
        if request.url.path.endswith("/investor_credentials"):
            return httpx.Response(204)
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = upsert_trades(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1", trades=[_trade(i) for i in range(2001)],
    )
    assert seen["sizes"] == [1000, 1000, 1]
    assert result["changed"] == 2001


def test_upsert_trades_ingest_error_raises():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(200, json=[_ACCOUNT])
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            return httpx.Response(500, text="db error")
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError, match="db error"):
        upsert_trades(
            client, supabase_url="https://example.supabase.co", service_key="svc",
            trading_account_id="acct-1", trades=[_trade(1)],
        )


def test_upsert_trades_fallback_writes_db_and_status():
    seen = {"urls": [], "prefer": []}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            return _rpc_missing()
        seen["urls"].append((request.method, str(request.url)))
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "acct-1",
                        "user_id": "user-1",
                        "name": "Live",
                        "pnl_denomination": "usd",
                    }
                ],
            )
        if request.url.path.endswith("/trades"):
            body = json.loads(request.content.decode())
            seen["trade_rows"] = body
            seen["prefer"].append(request.headers.get("prefer", ""))
            return httpx.Response(201, json=[])
        if request.url.path.endswith("/investor_credentials"):
            seen["status"] = json.loads(request.content.decode())
            return httpx.Response(204)
        return httpx.Response(404, json={"error": "missing"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = upsert_trades(
        client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        trading_account_id="acct-1",
        trades=[
            {
                "ticket": 1,
                "symbol": "EURUSD",
                "direction": "buy",
                "entry_price": 1,
                "exit_price": 2,
                "lot_size": 0.1,
                "pnl_usd": 5,
                "pnl_raw": 5,
                "r_value": 0,
                "open_time": "2026-01-01T10:00:00Z",
                "close_time": "2026-01-01T11:00:00Z",
            }
        ],
    )
    assert result["inserted"] == 1
    assert seen["trade_rows"][0]["user_id"] == "user-1"
    assert seen["status"]["last_sync_error"] is None
    # The old path cannot tell new from changed rows: no summary, the app shows a generic message.
    assert seen["status"]["last_sync_summary"] is None
    trade_posts = [u for m, u in seen["urls"] if m == "POST" and "/trades" in u]
    assert trade_posts and "on_conflict=account_id,ticket" in trade_posts[0]
    assert any("return=minimal" in p for p in seen["prefer"])


def test_upsert_trades_fallback_writes_each_row_once_when_mixed_r():
    """Rows with R and without R are homogeneous batches — no double upsert."""
    seen = {"trade_tickets": []}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            return _rpc_missing()
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "acct-1",
                        "user_id": "user-1",
                        "name": "Live",
                        "pnl_denomination": "usd",
                    }
                ],
            )
        if request.url.path.endswith("/trades"):
            body = json.loads(request.content.decode())
            seen["trade_tickets"].extend(row["ticket"] for row in body)
            return httpx.Response(201, json=[])
        if request.url.path.endswith("/investor_credentials"):
            return httpx.Response(204)
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    upsert_trades(
        client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        trading_account_id="acct-1",
        trades=[
            {
                "ticket": 1,
                "symbol": "EURUSD",
                "direction": "buy",
                "entry_price": 1,
                "exit_price": 2,
                "lot_size": 0.1,
                "pnl_usd": 5,
                "pnl_raw": 5,
                "r_value": 0,
                "open_time": "2026-01-01T10:00:00Z",
                "close_time": "2026-01-01T11:00:00Z",
            },
            {
                "ticket": 2,
                "symbol": "EURUSD",
                "direction": "sell",
                "entry_price": 1.2,
                "exit_price": 1.1,
                "lot_size": 0.1,
                "pnl_usd": 10,
                "pnl_raw": 10,
                "r_value": 2.0,
                "open_time": "2026-01-01T10:00:00Z",
                "close_time": "2026-01-01T11:00:00Z",
            },
        ],
    )
    assert sorted(seen["trade_tickets"]) == [1, 2]


def test_upsert_trades_fallback_chunks_large_batches():
    seen = {"batches": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            return _rpc_missing()
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "acct-1",
                        "user_id": "user-1",
                        "name": "Live",
                        "pnl_denomination": "usd",
                    }
                ],
            )
        if request.url.path.endswith("/trades"):
            body = json.loads(request.content.decode())
            seen["batches"] += 1
            assert len(body) <= 200
            return httpx.Response(201, json=[])
        if request.url.path.endswith("/investor_credentials"):
            return httpx.Response(204)
        return httpx.Response(404)

    trades = [
        {
            "ticket": i,
            "symbol": "EURUSD",
            "direction": "buy",
            "entry_price": 1,
            "exit_price": 2,
            "lot_size": 0.1,
            "pnl_usd": 1,
            "pnl_raw": 1,
            "r_value": 0,
            "open_time": "2026-01-01T10:00:00Z",
            "close_time": "2026-01-01T11:00:00Z",
        }
        for i in range(450)
    ]
    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = upsert_trades(
        client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        trading_account_id="acct-1",
        trades=trades,
    )
    assert result["inserted"] == 450
    assert seen["batches"] == 3


def test_record_sync_error_patches_credentials():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["payload"] = json.loads(request.content.decode())
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    record_sync_error(
        client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        trading_account_id="acct-1",
        error="Invalid investor credentials",
    )
    assert "Invalid" in seen["payload"]["last_sync_error"]


def test_account_has_cashflows():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/account_cashflows") and request.method == "GET":
            return httpx.Response(200, json=[{"id": "c1"}])
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    assert (
        account_has_cashflows(
            client,
            supabase_url="https://example.supabase.co",
            service_key="svc",
            trading_account_id="acct-1",
        )
        is True
    )


def test_upsert_cashflows_writes_deposits():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "acct-1",
                        "user_id": "user-1",
                        "name": "Live",
                        "pnl_denomination": "usd",
                    }
                ],
            )
        if request.url.path.endswith("/account_cashflows"):
            seen["rows"] = json.loads(request.content.decode())
            return httpx.Response(201, json=[])
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = upsert_cashflows(
        client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        trading_account_id="acct-1",
        cashflows=[
            {
                "ticket": 50,
                "op_type": "deposit",
                "amount": 1000,
                "pnl_raw": 1000,
                "comment": "Deposit",
                "open_time": "2026-01-01T09:00:00Z",
                "close_time": "2026-01-01T09:00:00Z",
            }
        ],
    )
    assert result["inserted"] == 1
    assert seen["rows"][0]["op_type"] == "deposit"
    assert seen["rows"][0]["amount"] == 1000
    assert seen["rows"][0]["source"] == "investor_bridge"


def test_trades_to_rows_passes_replaces_ticket():
    rows = trades_to_rows(
        [_trade(11) | {"replaces_ticket": 10}, _trade(12)], "user-1", _ACCOUNT, "investor_bridge"
    )
    assert rows[0]["replaces_ticket"] == 10
    assert "replaces_ticket" not in rows[1]


def test_upsert_trades_sends_replaces_ticket_to_ingest():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(200, json=[_ACCOUNT])
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            seen["rows"] = json.loads(request.content.decode())["p_rows"]
            return httpx.Response(200, json={"received": 1, "written": 0, "merged": 1})
        if request.url.path.endswith("/investor_credentials"):
            return httpx.Response(204)
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = upsert_trades(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1", trades=[_trade(11) | {"replaces_ticket": 10}],
    )
    assert seen["rows"][0]["replaces_ticket"] == 10
    assert result["changed"] == 1  # a merge counts as a change


def test_upsert_trades_fallback_drops_replaces_ticket():
    """PostgREST rejects unknown columns, so the plain upsert must not send it."""
    seen = {"rows": []}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            return _rpc_missing()
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(200, json=[_ACCOUNT])
        if request.url.path.endswith("/trades"):
            seen["rows"].extend(json.loads(request.content.decode()))
            return httpx.Response(201)
        if request.url.path.endswith("/investor_credentials"):
            return httpx.Response(204)
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    upsert_trades(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1", trades=[_trade(11) | {"replaces_ticket": 10}],
    )
    assert seen["rows"] and all("replaces_ticket" not in row for row in seen["rows"])


def _ingest_client(rpc_bodies):
    """Mock Supabase whose ingest RPC answers with rpc_bodies in turn; records the status PATCH."""
    seen = {"status": None}
    answers = list(rpc_bodies)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/trading_accounts"):
            return httpx.Response(200, json=[_ACCOUNT])
        if request.url.path.endswith("/rpc/ingest_synced_trades"):
            return httpx.Response(200, json=answers.pop(0))
        if request.url.path.endswith("/investor_credentials"):
            seen["status"] = json.loads(request.content.decode())
            return httpx.Response(204)
        return httpx.Response(500)

    return httpx.Client(transport=httpx.MockTransport(handler)), seen


def test_upsert_trades_saves_new_and_updated_counts_with_last_synced_at():
    client, seen = _ingest_client([{"received": 5, "written": 3, "merged": 1, "inserted": 2}])
    upsert_trades(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1", trades=[_trade(i) for i in range(5)],
    )
    assert seen["status"]["last_sync_summary"] == {"new": 2, "updated": 2}
    assert seen["status"]["last_synced_at"]


def test_upsert_trades_sums_new_counts_across_chunks():
    client, seen = _ingest_client([
        {"written": 1000, "merged": 0, "inserted": 400},
        {"written": 1, "merged": 0, "inserted": 1},
    ])
    upsert_trades(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1", trades=[_trade(i) for i in range(1001)],
    )
    assert seen["status"]["last_sync_summary"] == {"new": 401, "updated": 600}


def test_upsert_trades_without_inserted_count_saves_no_summary():
    # An ingest function from before 2026-12-11 does not report "inserted".
    client, seen = _ingest_client([{"received": 2, "written": 2, "merged": 0}])
    upsert_trades(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1", trades=[_trade(1), _trade(2)],
    )
    assert seen["status"]["last_sync_summary"] is None


def test_record_sync_success_says_nothing_changed():
    client, seen = _ingest_client([])
    record_sync_success(
        client, supabase_url="https://example.supabase.co", service_key="svc",
        trading_account_id="acct-1",
    )
    assert seen["status"]["last_sync_summary"] == {"new": 0, "updated": 0}
    assert seen["status"]["last_sync_error"] is None


def test_sync_summary():
    assert sync_summary(0, 0) == {"new": 0, "updated": 0}
    assert sync_summary(5, 5) == {"new": 5, "updated": 0}
    assert sync_summary(3, 1) == {"new": 1, "updated": 2}
    assert sync_summary(None, 1) is None
    assert sync_summary(3, None) is None
