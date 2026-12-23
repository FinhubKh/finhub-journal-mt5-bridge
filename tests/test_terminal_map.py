from pathlib import Path

from workers.terminal_lock import lock_key_for_terminal
from workers.terminal_map import list_terminal_slots, pick_terminal_path, resolve_terminal_path


def test_longest_prefix_wins(tmp_path: Path):
    a = tmp_path / "a" / "terminal64.exe"
    b = tmp_path / "b" / "terminal64.exe"
    a.parent.mkdir(); b.parent.mkdir()
    a.write_text("x"); b.write_text("x")
    default = tmp_path / "default" / "terminal64.exe"
    default.parent.mkdir(); default.write_text("x")

    map_path = tmp_path / "map.json"
    map_path.write_text(
        f'''{{
          "default": "{default.as_posix()}",
          "prefixes": {{
            "XM-": "{a.as_posix()}",
            "XMGlobal": "{b.as_posix()}"
          }}
        }}''',
        encoding="utf-8",
    )

    assert resolve_terminal_path(
        "XMGlobal-MT5 2",
        default_path=str(default),
        map_path=str(map_path),
    ) == str(b)

    assert resolve_terminal_path(
        "XM-MT5",
        default_path=str(default),
        map_path=str(map_path),
    ) == str(a)


def test_missing_mapped_file_falls_back(tmp_path: Path):
    default = tmp_path / "default" / "terminal64.exe"
    default.parent.mkdir(); default.write_text("x")
    map_path = tmp_path / "map.json"
    map_path.write_text(
        f'''{{
          "default": "{default.as_posix()}",
          "prefixes": {{
            "Exness-": "C:/does/not/exist/terminal64.exe"
          }}
        }}''',
        encoding="utf-8",
    )
    assert resolve_terminal_path(
        "Exness-MT5Real36",
        default_path=str(default),
        map_path=str(map_path),
    ) == str(default)


def test_lock_key_differs_by_terminal_path():
    a = lock_key_for_terminal("mt5", r"C:\finhubkh\mt5-slot-1\terminal64.exe", fallback_key="legacy")
    b = lock_key_for_terminal("mt5", r"C:\finhubkh\mt5-slot-2\terminal64.exe", fallback_key="legacy")
    assert a != b
    assert a.startswith("finhubkh:mt5:lock:")
    assert lock_key_for_terminal("mt4", "", fallback_key="legacy-mt4") == "legacy-mt4"


def test_list_terminal_slots_filters_missing(tmp_path: Path):
    slot1 = tmp_path / "slot1" / "terminal64.exe"
    slot1.parent.mkdir(); slot1.write_text("x")
    default = tmp_path / "default" / "terminal64.exe"
    default.parent.mkdir(); default.write_text("x")
    map_path = tmp_path / "map.json"
    map_path.write_text(
        f'''{{
          "default": "{default.as_posix()}",
          "slots": [
            "{slot1.as_posix()}",
            "{(tmp_path / "missing" / "terminal64.exe").as_posix()}"
          ],
          "prefixes": {{}}
        }}''',
        encoding="utf-8",
    )
    slots = list_terminal_slots(default_path=str(default), map_path=str(map_path))
    assert str(slot1) in slots
    assert str(default) in slots
    assert len(slots) == 2


class _FakeRedis:
    def __init__(self, held_keys=None):
        self.held = set(held_keys or [])

    def get(self, key):
        return "1" if key in self.held else None


def test_pick_terminal_path_skips_held_slot(tmp_path: Path):
    slot1 = tmp_path / "slot1" / "terminal64.exe"
    slot2 = tmp_path / "slot2" / "terminal64.exe"
    slot1.parent.mkdir(); slot2.parent.mkdir()
    slot1.write_text("x"); slot2.write_text("x")
    map_path = tmp_path / "map.json"
    map_path.write_text(
        f'''{{
          "default": "{slot1.as_posix()}",
          "slots": ["{slot1.as_posix()}", "{slot2.as_posix()}"],
          "prefixes": {{}}
        }}''',
        encoding="utf-8",
    )
    held_key = lock_key_for_terminal("mt5", str(slot1), fallback_key="legacy")
    redis = _FakeRedis(held_keys={held_key})
    picked = pick_terminal_path(
        "UnknownBroker",
        platform="mt5",
        default_path=str(slot1),
        map_path=str(map_path),
        redis_client=redis,
        fallback_lock_key="legacy",
    )
    assert picked == str(slot2)


class _SlotRedis:
    """Fake Redis with lock keys and slot-login keys."""

    def __init__(self, held_keys=None, values=None):
        self.held = set(held_keys or [])
        self.values = dict(values or {})

    def get(self, key):
        if key in self.held:
            return "1"
        return self.values.get(key)

    def setex(self, key, _ttl, value):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)


def _three_slots(tmp_path: Path):
    slots = []
    for name in ("slot1", "slot2", "slot3"):
        exe = tmp_path / name / "terminal64.exe"
        exe.parent.mkdir()
        exe.write_text("x")
        slots.append(str(exe))
    map_path = tmp_path / "map.json"
    map_path.write_text(
        '{"default": "%s", "slots": ["%s", "%s", "%s"], "prefixes": {}}'
        % (Path(slots[0]).as_posix(), *(Path(s).as_posix() for s in slots)),
        encoding="utf-8",
    )
    return slots, str(map_path)


def test_pick_terminal_path_reuses_slot_logged_into_same_account(tmp_path: Path):
    from workers.terminal_map import remember_slot_login

    slots, map_path = _three_slots(tmp_path)
    redis = _SlotRedis()
    remember_slot_login(redis, "mt5", slots[0], 111)
    remember_slot_login(redis, "mt5", slots[2], 222)
    picked = pick_terminal_path(
        "UnknownBroker", platform="mt5", default_path=slots[0], map_path=map_path,
        redis_client=redis, fallback_lock_key="legacy", login="222",
    )
    assert picked == slots[2]


def test_pick_terminal_path_keeps_other_warm_sessions_when_idle_slot_free(tmp_path: Path):
    from workers.terminal_map import remember_slot_login

    slots, map_path = _three_slots(tmp_path)
    redis = _SlotRedis()
    remember_slot_login(redis, "mt5", slots[0], 111)
    picked = pick_terminal_path(
        "UnknownBroker", platform="mt5", default_path=slots[0], map_path=map_path,
        redis_client=redis, fallback_lock_key="legacy", login=333,
    )
    # slots[0] is the default (preferred) path and free, so it still wins over an idle slot.
    assert picked == slots[0]

    held = lock_key_for_terminal("mt5", slots[0], fallback_key="legacy")
    remember_slot_login(redis, "mt5", slots[1], 444)
    redis.held.add(held)
    picked = pick_terminal_path(
        "UnknownBroker", platform="mt5", default_path=slots[0], map_path=map_path,
        redis_client=redis, fallback_lock_key="legacy", login=333,
    )
    assert picked == slots[2]  # slot2 holds account 444; slot3 is idle


def test_pick_terminal_path_skips_busy_slot_even_if_logged_in(tmp_path: Path):
    from workers.terminal_map import remember_slot_login

    slots, map_path = _three_slots(tmp_path)
    redis = _SlotRedis()
    remember_slot_login(redis, "mt5", slots[1], 555)
    redis.held.add(lock_key_for_terminal("mt5", slots[1], fallback_key="legacy"))
    picked = pick_terminal_path(
        "UnknownBroker", platform="mt5", default_path=slots[0], map_path=map_path,
        redis_client=redis, fallback_lock_key="legacy", login=555,
    )
    assert picked == slots[0]


def test_remember_slot_login_none_forgets(tmp_path: Path):
    from workers.terminal_map import remember_slot_login, slot_login_key

    slots, _ = _three_slots(tmp_path)
    redis = _SlotRedis()
    remember_slot_login(redis, "mt5", slots[0], 111)
    assert redis.values[slot_login_key("mt5", slots[0])] == "111"
    remember_slot_login(redis, "mt5", slots[0], None)
    assert slot_login_key("mt5", slots[0]) not in redis.values


def test_load_map_accepts_utf8_bom(tmp_path: Path):
    """PowerShell Set-Content -Encoding UTF8 writes a BOM; the map must still load."""
    exe = tmp_path / "slot1" / "terminal64.exe"
    exe.parent.mkdir()
    exe.write_text("x")
    map_path = tmp_path / "map.json"
    map_path.write_bytes(b"\xef\xbb\xbf" + ('{"default": "%s", "slots": [], "prefixes": {}}' % exe.as_posix()).encode())
    assert list_terminal_slots(default_path="", map_path=str(map_path)) == [str(exe)]


def test_pick_terminal_path_never_falls_back_to_generic_slot_for_prefix_broker(tmp_path: Path):
    """Branded broker terminals must wait on their lock instead of failing on generic MetaQuotes slots."""
    exness = tmp_path / "exness" / "terminal64.exe"
    slot1 = tmp_path / "slot1" / "terminal64.exe"
    exness.parent.mkdir(); slot1.parent.mkdir()
    exness.write_text("x"); slot1.write_text("x")
    map_path = tmp_path / "map.json"
    map_path.write_text(
        f'''{{
          "default": "{slot1.as_posix()}",
          "slots": ["{slot1.as_posix()}"],
          "prefixes": {{"Exness-": "{exness.as_posix()}"}}
        }}''',
        encoding="utf-8",
    )
    redis = _FakeRedis(held_keys={lock_key_for_terminal("mt5", str(exness), fallback_key="legacy")})
    picked = pick_terminal_path(
        "Exness-MT5Real28",
        platform="mt5",
        default_path=str(slot1),
        map_path=str(map_path),
        redis_client=redis,
        fallback_lock_key="legacy",
        login=12345,
    )
    assert picked == str(exness)


def test_pick_terminal_path_balances_across_broker_prefix_list(tmp_path: Path):
    ex1 = tmp_path / "exness1" / "terminal64.exe"
    ex2 = tmp_path / "exness2" / "terminal64.exe"
    generic = tmp_path / "slot1" / "terminal64.exe"
    for p in (ex1, ex2, generic):
        p.parent.mkdir()
        p.write_text("x")
    map_path = tmp_path / "map.json"
    map_path.write_text(
        f'''{{
          "default": "{generic.as_posix()}",
          "slots": ["{generic.as_posix()}"],
          "prefixes": {{"Exness-": ["{ex1.as_posix()}", "{ex2.as_posix()}"]}}
        }}''',
        encoding="utf-8",
    )
    redis = _FakeRedis(held_keys={lock_key_for_terminal("mt5", str(ex1), fallback_key="legacy")})
    picked = pick_terminal_path(
        "Exness-MT5Real15",
        platform="mt5",
        default_path=str(generic),
        map_path=str(map_path),
        redis_client=redis,
        fallback_lock_key="legacy",
    )
    assert picked == str(ex2)
