"""Discord bot controller for Avnii Project (UNLIMITED GLORY BOT).

Supports multi-user isolation: every Discord user creates, remembers, and
deletes only their own accounts (persisted per-user in
user_accounts/<discord_user_id>.json with isolated squad IDs and ephemeral
responses).
"""
import asyncio
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import discord
from aiohttp import web
from discord import app_commands
from discord.ext import tasks

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
ENV_PATH = BASE_DIR / ".env"
USER_ACCOUNTS_DIR = BASE_DIR / "user_accounts"
SQUAD_MAP_PATH = USER_ACCOUNTS_DIR / "_squad_map.json"
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

BOT_NAME = "Avnii"
AVNII_BIO = "Avnii"
SQUAD_BLOCK_SIZE = 100  # Squad IDs reserved per Discord user (up to 400 accounts/user)

DEFAULT_CONFIG: Dict[str, Any] = {
    "discord_token": "YOUR_DISCORD_BOT_TOKEN",
    "allowed_user_ids": [],
    "log_channel_id": 0,
    "guild_id": 0,
    "default_region": "BD",
}

_STORAGE_LOCK = threading.Lock()


BENGALI_RE = re.compile(r"[\u0980-\u09FF]+")
_BENGALI_TRANSLATIONS = (
    ("রিট্রাই ২০ সেকেন্ড পর", "retry in 20s"),
    ("গেমে প্রবেশ:", "Match entry:"),
    ("জন সবাই সঠিকভাবে ম্যাচের মধ্যে গিয়েছে!", "players entered match!"),
    ("জন ম্যাচে গিয়েছে | যেতে পারেনি (অনলাইন):", "players entered match | idle:"),
    ("→ ম্যাচ শেষে পরবর্তী ম্যাচে গ্রুপে ডেকে নেওয়া হবে!", "-> will regroup after match"),
    ("ম্যাচ সম্পূর্ণ! অল", "Match complete! All"),
    ("বটস লবিতে ফিরেছে...", "bots returned to lobby."),
    ("আগের ম্যাচে ছিল না — ম্যাচ শেষে গ্রুপ নতুন করে তৈরি হচ্ছে...", "missed previous match — recreating squad..."),
    ("লিডার ", "Leader "),
    ("জন বট (", "bot(s) ("),
    (") আগের ম্যাচে যায়নি/বাইরে ছিল — গ্রুপে ডাকা হচ্ছে...", ") missed previous match — inviting to squad..."),
    ("কে গ্রুপে ডাকা হয়েছে", "invited to squad"),
    ("TEAM রি-ম্যাচ:", "TEAM rematch:"),
    ("সরাসরি পরবর্তী ম্যাচ শুরু করছে...", "starting next match directly..."),
    ("অপেক্ষা শেষ, পরের ম্যাচ শুরু করা হচ্ছে...", "sync complete, starting next match..."),
)


def _strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", str(text)).strip()


def _sanitize_discord_log(text: str) -> str:
    """Strip ANSI codes and translate/remove Bengali text before sending to Discord."""
    clean = _strip_ansi(text)
    if not clean:
        return ""
    for bn, en in _BENGALI_TRANSLATIONS:
        if bn in clean:
            clean = clean.replace(bn, en)
    clean = BENGALI_RE.sub("", clean)
    clean = re.sub(r"\(\s*\)", "", clean)
    clean = re.sub(r"[ \t]{2,}", " ", clean).strip()
    return clean


async def _await_sock_fd(loop: Any, sock: Any, is_write: bool, op: Callable[[], Any]) -> Any:
    """Wait for a non-blocking socket operation using selector reader/writer callbacks."""
    try:
        return op()
    except (BlockingIOError, InterruptedError):
        pass
    fd = sock.fileno()
    fut = loop.create_future()
    reg = loop.add_writer if is_write else loop.add_reader
    unreg = loop.remove_writer if is_write else loop.remove_reader

    def _on_ready() -> None:
        if fut.done():
            unreg(fd)
            return
        try:
            res = op()
        except (BlockingIOError, InterruptedError):
            return
        except BaseException as exc:
            unreg(fd)
            fut.set_exception(exc)
        else:
            unreg(fd)
            fut.set_result(res)

    def _on_done(_fut: asyncio.Future) -> None:
        try:
            unreg(fd)
        except Exception:
            pass

    fut.add_done_callback(_on_done)
    reg(fd, _on_ready)
    return await fut


def _ensure_udp_loop_methods() -> None:
    """Polyfill asyncio loop.sock_sendto and loop.sock_recvfrom on Python < 3.11."""
    base = asyncio.BaseEventLoop
    if not hasattr(base, "sock_sendto"):
        async def sock_sendto(self, sock, data, address):
            return await _await_sock_fd(self, sock, True, lambda: sock.sendto(data, address))
        base.sock_sendto = sock_sendto
    if not hasattr(base, "sock_recvfrom"):
        async def sock_recvfrom(self, sock, bufsize):
            return await _await_sock_fd(self, sock, False, lambda: sock.recvfrom(bufsize))
        base.sock_recvfrom = sock_recvfrom


def _running_bot_loop(bot: Any) -> Optional[asyncio.AbstractEventLoop]:
    """Return bot's running asyncio loop, or None when uninitialized."""
    try:
        loop = getattr(bot, "loop", None)
        if isinstance(loop, asyncio.AbstractEventLoop) and loop.is_running():
            return loop
    except AttributeError:
        pass
    return None


def _load_env_file() -> None:
    if not ENV_PATH.exists():
        return
    for raw_line in ENV_PATH.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def load_config() -> Dict[str, Any]:
    _load_env_file()
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_PATH.exists():
        try:
            data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                cfg.update(data)
        except Exception as exc:
            print(f"[WARN] Failed to read config.json: {exc}")
    else:
        save_config(cfg)

    env_token = os.environ.get("DISCORD_TOKEN", "").strip()
    if env_token:
        cfg["discord_token"] = env_token
    proxy_url = os.environ.get("PROXY_URL", "").strip() or str(cfg.get("proxy_url", "")).strip()
    if proxy_url:
        os.environ.setdefault("HTTP_PROXY", proxy_url)
        os.environ.setdefault("HTTPS_PROXY", proxy_url)
    return cfg


def save_config(cfg: Dict[str, Any]) -> None:
    tmp = CONFIG_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(cfg, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(CONFIG_PATH)


def _format_uptime(seconds: float) -> str:
    secs = max(0, int(seconds))
    hrs, rem = divmod(secs, 3600)
    mins, secs = divmod(rem, 60)
    return f"{hrs}h {mins}m {secs}s" if hrs else f"{mins}m {secs}s"


def _ensure_user_dir() -> None:
    USER_ACCOUNTS_DIR.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(USER_ACCOUNTS_DIR, 0o700)
    except OSError:
        pass


def _user_file(user_id: int) -> Path:
    uid_int = int(user_id)
    _ensure_user_dir()
    return USER_ACCOUNTS_DIR / f"{uid_int}.json"


def _write_user_list_unlocked(path: Path, accounts: List[Dict[str, Any]]) -> None:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(accounts, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    tmp.replace(path)


def _read_user_list_unlocked(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return []
    if not isinstance(raw, list):
        return []
    return [
        a for a in raw
        if isinstance(a, dict) and str(a.get("uid", "")).strip() and str(a.get("password", "")).strip()
    ]


def load_user_accounts(user_id: int) -> List[Dict[str, Any]]:
    path = _user_file(user_id)
    with _STORAGE_LOCK:
        return _read_user_list_unlocked(path)


def save_user_accounts(user_id: int, new_accounts: List[Dict[str, Any]]) -> Tuple[int, int]:
    """Merge/persist created accounts into the user's private memory file."""
    path = _user_file(user_id)
    with _STORAGE_LOCK:
        existing = _read_user_list_unlocked(path)
        by_uid: Dict[str, Dict[str, Any]] = {str(a["uid"]): a for a in existing}
        added = 0
        for acc in new_accounts:
            uid = str(acc.get("uid", "")).strip()
            if not uid:
                continue
            prev = by_uid.get(uid, {})
            if uid not in by_uid:
                added += 1
            merged_acc = dict(prev)
            merged_acc.update(acc)
            merged_acc.setdefault("total_matches", int(prev.get("total_matches", 0)))
            merged_acc.setdefault("total_exp_gained", int(prev.get("total_exp_gained", 0)))
            by_uid[uid] = merged_acc

        merged = list(by_uid.values())
        _write_user_list_unlocked(path, merged)
        return added, len(merged)


def update_user_account_stats(user_id: int, stats_by_uid: Dict[str, Dict[str, Any]]) -> None:
    """Persist live match/EXP/level metrics into the user's private memory file."""
    if not stats_by_uid:
        return
    path = _user_file(user_id)
    with _STORAGE_LOCK:
        existing = _read_user_list_unlocked(path)
        if not existing:
            return
        changed = False
        now_str = time.strftime("%Y-%m-%d %H:%M:%S")
        for acc in existing:
            uid = str(acc.get("uid", ""))
            live = stats_by_uid.get(uid)
            if not live:
                continue
            run_matches = int(live.get("matches", 0))
            run_exp = int(live.get("gained_exp", 0))
            base_matches = int(acc.get("_session_base_matches", acc.get("total_matches", 0)))
            base_exp = int(acc.get("_session_base_exp", acc.get("total_exp_gained", 0)))
            # Track cumulative totals across restarts without double-counting in one run
            if "_session_run_id" not in acc or acc["_session_run_id"] != live.get("_run_id"):
                acc["_session_run_id"] = live.get("_run_id")
                acc["_session_base_matches"] = int(acc.get("total_matches", 0))
                acc["_session_base_exp"] = int(acc.get("total_exp_gained", 0))
                base_matches = acc["_session_base_matches"]
                base_exp = acc["_session_base_exp"]

            new_total_matches = base_matches + run_matches
            new_total_exp = base_exp + run_exp
            game_id = str(live.get("_game_id") or "").strip()
            if (
                new_total_matches != acc.get("total_matches")
                or new_total_exp != acc.get("total_exp_gained")
                or live.get("level") != acc.get("level")
                or live.get("status") != acc.get("last_status")
                or (game_id and game_id != acc.get("account_id"))
            ):
                acc["total_matches"] = new_total_matches
                acc["total_exp_gained"] = new_total_exp
                if game_id:
                    acc["account_id"] = game_id
                if live.get("level") is not None:
                    acc["level"] = live.get("level")
                if live.get("exp") is not None:
                    acc["exp"] = live.get("exp")
                acc["last_status"] = str(live.get("status", "OFFLINE"))
                acc["last_seen"] = now_str
                changed = True
        if changed:
            _write_user_list_unlocked(path, existing)


def _game_uid(acc: Dict[str, Any]) -> str:
    """Return the Free Fire in-game player UID when known, falling back to auth UID."""
    gid = str(acc.get("account_id") or "").strip()
    return gid or str(acc.get("uid") or "?")


def _match_user_accounts(saved: List[Dict[str, Any]], raw_target: str) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Match accounts by either in-game account_id or auth uid."""
    tokens = [tok for tok in re.split(r"[\s,]+", raw_target.strip()) if tok]
    matched: List[Dict[str, Any]] = []
    seen_auth: Set[str] = set()
    matched_tokens: Set[str] = set()
    for acc in saved:
        auth_id = str(acc.get("uid") or "").strip()
        game_id = str(acc.get("account_id") or "").strip()
        hits = [t for t in tokens if t in (auth_id, game_id)]
        if hits:
            matched_tokens.update(hits)
            if auth_id and auth_id not in seen_auth:
                seen_auth.add(auth_id)
                matched.append(acc)
    not_found = sorted(set(tokens) - matched_tokens)
    return matched, not_found


def delete_user_accounts(user_id: int, target_uids: Optional[Set[str]] = None) -> Tuple[int, int]:
    """Delete specified UIDs (or all if target_uids is None) from a user's private memory."""
    path = _user_file(user_id)
    with _STORAGE_LOCK:
        existing = _read_user_list_unlocked(path)
        if not existing:
            return 0, 0
        if target_uids is None:
            deleted = len(existing)
            _write_user_list_unlocked(path, [])
            return deleted, 0

        kept = [a for a in existing if str(a.get("uid", "")) not in target_uids]
        deleted = len(existing) - len(kept)
        if deleted:
            _write_user_list_unlocked(path, kept)
        return deleted, len(kept)


def get_user_squad_base(user_id: int) -> int:
    key = str(int(user_id))
    _ensure_user_dir()
    with _STORAGE_LOCK:
        mapping: Dict[str, int] = {}
        if SQUAD_MAP_PATH.exists():
            try:
                data = json.loads(SQUAD_MAP_PATH.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    mapping = {str(k): int(v) for k, v in data.items()}
            except Exception:
                mapping = {}

        if key not in mapping:
            next_base = (max(mapping.values()) + SQUAD_BLOCK_SIZE) if mapping else 0
            mapping[key] = next_base
            tmp = SQUAD_MAP_PATH.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(mapping, indent=2) + "\n", encoding="utf-8")
            tmp.replace(SQUAD_MAP_PATH)
        return mapping[key]


class EngineController:
    """Manages per-user workers, isolated squad slots, persistent memory, and logs."""

    def __init__(self, bot: "AvniiDiscordBot") -> None:
        self.bot = bot
        self._engine = None
        self._engine_lock = threading.Lock()
        self._log_hooked = False
        self.watchdog_task: Optional[asyncio.Task] = None
        self.user_workers: Dict[int, Dict[str, asyncio.Task]] = {}
        self.user_squads: Dict[int, Dict[int, List[tuple]]] = {}
        self.user_started_at: Dict[int, float] = {}
        self.user_run_id: Dict[int, str] = {}
        self.user_creating: Set[int] = set()
        self.user_memory: Dict[int, Dict[str, Dict[str, Any]]] = {}
        self.user_events: Dict[int, List[str]] = {}
        self.user_udp_issue: Dict[int, str] = {}
        self._id_to_user: Dict[str, int] = {}
        self._uid_to_squad: Dict[str, Tuple[int, int]] = {}
        self._squad_last_active: Dict[Tuple[int, int], float] = {}
        self._squad_match_found_at: Dict[Tuple[int, int], float] = {}
        self.last_match_report: int = 0
        self.last_exp_report: int = 0

    def preload_memory(self) -> int:
        """Load all saved user_accounts/*.json into in-memory cache on startup."""
        _ensure_user_dir()
        total_accounts = 0
        for fp in USER_ACCOUNTS_DIR.glob("*.json"):
            if fp.name.startswith("_"):
                continue
            try:
                user_id = int(fp.stem)
            except ValueError:
                continue
            accs = load_user_accounts(user_id)
            self.user_memory[user_id] = {str(a["uid"]): a for a in accs}
            total_accounts += len(accs)
        return total_accounts

    def refresh_user_memory(self, user_id: int) -> List[Dict[str, Any]]:
        accs = load_user_accounts(user_id)
        self.user_memory[user_id] = {str(a["uid"]): a for a in accs}
        return accs

    def _resolve_live_account(self, auth_uid: str, acc: Optional[Dict[str, Any]] = None) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        st = self.state
        candidates: List[str] = []
        if acc and acc.get("account_id"):
            candidates.append(str(acc["account_id"]).strip())
        mapped_gid = st.auth_to_game_id.get(auth_uid) if hasattr(st, "auth_to_game_id") else None
        if mapped_gid:
            candidates.append(str(mapped_gid).strip())
        candidates.append(auth_uid)
        for key in candidates:
            if key and key in st.accounts:
                return st.accounts[key], (str(mapped_gid or (acc.get("account_id") if acc else "") or "").strip() or None)
        return None, (str(mapped_gid).strip() if mapped_gid else None)

    def sync_user_stats(self, user_id: int) -> None:
        if self._engine is None:
            return
        workers = self.user_workers.get(user_id, {})
        mem = self.user_memory.get(user_id, {})
        owned = set(mem.keys()) | set(workers.keys())
        if not owned:
            return
        run_id = self.user_run_id.get(user_id, "init")
        stats_by_uid: Dict[str, Dict[str, Any]] = {}
        for uid in owned:
            live, game_id = self._resolve_live_account(uid, mem.get(uid))
            if live:
                copy_live = dict(live)
                copy_live["_run_id"] = run_id
                if game_id:
                    copy_live["_game_id"] = game_id
                    self._id_to_user[game_id] = user_id
                stats_by_uid[uid] = copy_live
        if stats_by_uid:
            update_user_account_stats(user_id, stats_by_uid)
            self.refresh_user_memory(user_id)

    def sync_all_stats(self) -> None:
        for user_id in list(set(self.user_workers.keys()) | set(self.user_memory.keys())):
            self.sync_user_stats(user_id)

    @property
    def engine(self):
        if self._engine is None:
            with self._engine_lock:
                if self._engine is None:
                    try:
                        import main as engine_mod
                    except SystemExit as exc:
                        raise RuntimeError(
                            f"Engine blocked at startup (Ck.txt offline or patch OFF, exit={exc.code})."
                        ) from exc
                    self._engine = engine_mod
                    self._engine.IIIllllIlIIIl = AVNII_BIO
                    async def _disabled_process_restart(*_args, **_kwargs) -> None:
                        self.bot.enqueue_log(
                            "WARN",
                            "Suppressed main.py process restart (IIIIlIlIlllllIIl) in Discord multi-user mode.",
                        )
                    self._engine.IIIIlIlIlllllIIl = _disabled_process_restart
                    self._hook_logs()
        return self._engine

    async def _ensure_engine(self):
        """Return the loaded main.py engine without blocking the asyncio loop."""
        if self._engine is None:
            return await asyncio.to_thread(lambda: self.engine)
        return self._engine

    @property
    def state(self):
        return self.engine.IIIllIll

    def _hook_logs(self) -> None:
        if self._log_hooked:
            return
        state = self._engine.IIIllIll
        orig_log = state.log

        def wrapped_log(msg: Any, level: str = "info") -> None:
            orig_log(msg, level=level)
            clean = _sanitize_discord_log(msg)
            if not clean:
                return
            self._record_user_event(clean, str(level).upper())
            loop = _running_bot_loop(self.bot)
            if loop is not None:
                loop.call_soon_threadsafe(self.bot.enqueue_log, str(level).upper(), clean)

        state.log = wrapped_log
        self._log_hooked = True

    def _register_user_ids(self, user_id: int, account_dicts: List[Dict[str, Any]]) -> None:
        for acc in account_dicts:
            for key in (acc.get("uid"), acc.get("account_id")):
                val = str(key or "").strip()
                if val:
                    self._id_to_user[val] = user_id

    def _resolve_squad_key(self, clean: str, user_id: int) -> Optional[Tuple[int, int]]:
        for tok in re.findall(r"\b\d{6,15}\b", clean):
            sk = self._uid_to_squad.get(tok)
            if sk and sk[0] == user_id:
                return sk
            if self._engine is not None:
                mapped_auth = self.state.game_to_auth_id.get(tok)
                if mapped_auth and mapped_auth in self._uid_to_squad:
                    self._uid_to_squad[tok] = self._uid_to_squad[mapped_auth]
                    if self._uid_to_squad[tok][0] == user_id:
                        return self._uid_to_squad[tok]
        return None

    def _record_user_event(self, clean: str, level: str) -> None:
        if "[MOVE]" in clean or "TEAM Code:" in clean:
            return
        keywords = (
            "Match Found",
            "CS Match #",
            "UDP session",
            "JOIN_MATCH_FINISHED",
            "Playing CS",
            "Match finished",
            "FAIL",
            "No response",
            "MATCH-TIMEOUT",
            "MATCH-DONE",
            "start sent",
            "creating CS Squad",
            "disconnected",
            "blocked",
        )
        if level not in ("ERROR", "FAIL", "WARN", "WARNING") and not any(k in clean for k in keywords):
            return
        matched_users: Set[int] = set()
        for tok in re.findall(r"\b\d{6,15}\b", clean):
            uid = self._id_to_user.get(tok)
            if uid is not None:
                matched_users.add(uid)
        if not matched_users:
            return
        now = time.time()
        short_line = f"[{time.strftime('%H:%M:%S')}] {clean}"[:160]
        for uid in matched_users:
            buf = self.user_events.setdefault(uid, [])
            buf.append(short_line)
            if len(buf) > 8:
                del buf[:-8]
            if "No response" in clean or "sock_sendto" in clean or "FAIL ▸ CS" in clean:
                self.user_udp_issue[uid] = clean[:180]
            sk = self._resolve_squad_key(clean, uid)
            if sk is not None:
                if "Match Found" in clean:
                    self._squad_match_found_at.setdefault(sk, now)
                elif "UDP session" in clean or "JOIN_MATCH_FINISHED" in clean or "Playing CS" in clean:
                    self._squad_match_found_at.pop(sk, None)
                    self._squad_last_active[sk] = now

    def is_user_running(self, user_id: int) -> bool:
        workers = self.user_workers.get(user_id, {})
        return any(not t.done() for t in workers.values())

    def is_any_running(self) -> bool:
        return any(self.is_user_running(uid) for uid in list(self.user_workers))

    def _collect_engine_keys(self, user_id: int, auth_uid: str) -> List[str]:
        st = self.state
        acc = self.user_memory.get(user_id, {}).get(auth_uid)
        game_id = str(acc.get("account_id") or "").strip() if acc else ""
        if not game_id and hasattr(st, "auth_to_game_id"):
            mapped = st.auth_to_game_id.get(auth_uid)
            if mapped:
                game_id = str(mapped).strip()
        keys = [auth_uid]
        if game_id and game_id != auth_uid:
            keys.append(game_id)
        return keys

    def _set_paused_state(self, user_id: int, uids: List[str], paused: bool) -> None:
        if self._engine is None or not hasattr(self.state, "paused"):
            return
        for uid in uids:
            for key in self._collect_engine_keys(user_id, str(uid)):
                if paused:
                    self.state.paused.add(key)
                else:
                    self.state.paused.discard(key)

    def _clear_engine_state(self, user_id: int, auth_uid: str, fallback_squad_id: Optional[int] = None) -> None:
        eng = self._engine
        st = self.state
        acc = self.user_memory.get(user_id, {}).get(auth_uid)
        game_id = str(acc.get("account_id") or "").strip() if acc else ""
        if hasattr(st, "auth_to_game_id"):
            mapped = st.auth_to_game_id.pop(auth_uid, None)
            if mapped and not game_id:
                game_id = str(mapped).strip()
        if game_id and hasattr(st, "game_to_auth_id"):
            st.game_to_auth_id.pop(game_id, None)

        auth_to_squad = getattr(eng, "lIllIIllIl", None) if eng is not None else None
        squads_map = getattr(eng, "IIlIlIlIllIIIII", None) if eng is not None else None
        match_counts = getattr(eng, "lIlIIIlIIII", None) if eng is not None else None
        keys = [k for k in (auth_uid, game_id) if k]
        squad_ids: Set[int] = set()
        if fallback_squad_id is not None:
            squad_ids.add(int(fallback_squad_id))

        for key in keys:
            st.account_workers.pop(key, None)
            st.accounts.pop(key, None)
            if isinstance(match_counts, dict):
                match_counts.pop(key, None)
            if isinstance(auth_to_squad, dict):
                sq_id = auth_to_squad.pop(key, None)
                if sq_id is not None:
                    squad_ids.add(int(sq_id))
            mapped_sq = self._uid_to_squad.pop(key, None)
            if mapped_sq is not None:
                squad_ids.add(int(mapped_sq[1]))

        if isinstance(squads_map, dict):
            for sq_id in squad_ids:
                sq = squads_map.get(sq_id)
                if not isinstance(sq, dict):
                    continue
                for key in keys:
                    sq.get("auth_members", set()).discard(key)
                    sq.get("game_members", set()).discard(key)
                    sq.get("in_match", set()).discard(key)
                    sq.get("last_match_players", set()).discard(key)
                    sq.get("needs_reinvite", set()).discard(key)
                    ts = sq.get("team_state")
                    if isinstance(ts, dict):
                        peers = ts.get("peers")
                        if isinstance(peers, dict):
                            peers.pop(key, None)
                        if str(ts.get("leader_uid") or "") == key:
                            ts["leader_uid"] = None
                            ts["team_code"] = None
                    stuck = sq.get("stuck_state")
                    if isinstance(stuck, dict):
                        its = stuck.get("in_team_since")
                        if isinstance(its, dict):
                            its.pop(key, None)
                if not sq.get("auth_members") and not sq.get("game_members"):
                    squads_map.pop(sq_id, None)

    def _cancel_orphan_account_tasks(self, target_keys: Set[str]) -> List[asyncio.Task]:
        """Cancel any detached child match/move asyncio tasks belonging to target_keys."""
        extra: List[asyncio.Task] = []
        current = asyncio.current_task()
        for t in asyncio.all_tasks():
            if t is current or t.done():
                continue
            coro = t.get_coro()
            frame = getattr(coro, "cr_frame", None)
            if frame is None:
                continue
            try:
                loc = frame.f_locals
                uid_val = loc.get("lIlIllIIlIIl") or loc.get("account_id") or loc.get("lIIIIIlIl") or loc.get("llIIIllIlIlIlIlIlI")
                self_obj = loc.get("self")
                if uid_val is None and self_obj is not None:
                    uid_val = getattr(self_obj, "account_id", None)
                if uid_val is not None and str(uid_val) in target_keys:
                    t.cancel()
                    extra.append(t)
            except Exception:
                continue
        return extra

    async def _stop_worker_tasks(
        self,
        user_id: int,
        tasks_by_uid: Dict[str, Optional[asyncio.Task]],
    ) -> int:
        """Pause, cancel (including child match/move tasks), wait up to 4s, and clear state."""
        target_uids = list(tasks_by_uid.keys())
        if not target_uids:
            return 0
        all_keys: Set[str] = set()
        for uid in target_uids:
            all_keys.update(self._collect_engine_keys(user_id, str(uid)))

        self._set_paused_state(user_id, target_uids, True)
        st = self.state
        close_writers = getattr(st, "close_writers_for_account", None)
        cancelled = 0
        to_await: List[asyncio.Task] = []
        for task in tasks_by_uid.values():
            if task is not None:
                if not task.done():
                    task.cancel()
                    cancelled += 1
                to_await.append(task)
        to_await.extend(self._cancel_orphan_account_tasks(all_keys))
        if callable(close_writers):
            for key in all_keys:
                try:
                    close_writers(key)
                except Exception:
                    pass
        if to_await:
            await asyncio.wait(to_await, timeout=8.0)
            remaining = [t for t in to_await if not t.done()]
            if remaining:
                for t in remaining:
                    t.cancel()
                if callable(close_writers):
                    for key in all_keys:
                        try:
                            close_writers(key)
                        except Exception:
                            pass
                await asyncio.wait(remaining, timeout=3.0)
        for uid in target_uids:
            self._clear_engine_state(user_id, uid)
        return cancelled

    async def stop_specific_user_workers(self, user_id: int, target_uids: Set[str]) -> int:
        if self._engine is None or not target_uids:
            return 0
        self.sync_user_stats(user_id)
        workers = self.user_workers.get(user_id, {})
        popped = {uid: workers.pop(uid, None) for uid in list(target_uids)}
        cancelled = await self._stop_worker_tasks(user_id, popped)
        if not workers:
            self.user_workers.pop(user_id, None)
            self.user_squads.pop(user_id, None)
            self.user_started_at.pop(user_id, None)
            for sk in [k for k in self._squad_last_active if k[0] == user_id]:
                self._squad_last_active.pop(sk, None)
                self._squad_match_found_at.pop(sk, None)
        if not self.is_any_running() and self.watchdog_task and not self.watchdog_task.done():
            self.watchdog_task.cancel()
            await asyncio.wait([self.watchdog_task], timeout=3.0)
            self.watchdog_task = None
        return cancelled

    async def stop_user_workers(self, user_id: int) -> int:
        if self._engine is None:
            return 0
        self.sync_user_stats(user_id)
        workers = self.user_workers.pop(user_id, {})
        sq_map = self.user_squads.pop(user_id, {})
        for sk in [k for k in self._squad_last_active if k[0] == user_id]:
            self._squad_last_active.pop(sk, None)
            self._squad_match_found_at.pop(sk, None)
        cancelled = await self._stop_worker_tasks(user_id, workers)
        for sq_id, members in sq_map.items():
            for uid, *_ in members:
                self._clear_engine_state(user_id, uid, fallback_squad_id=sq_id)
        self.user_started_at.pop(user_id, None)

        if not self.is_any_running() and self.watchdog_task and not self.watchdog_task.done():
            self.watchdog_task.cancel()
            await asyncio.wait([self.watchdog_task], timeout=3.0)
            self.watchdog_task = None
        return cancelled

    async def stop_all_workers(self) -> int:
        total = 0
        for user_id in list(self.user_workers.keys()):
            total += await self.stop_user_workers(user_id)
        return total

    async def start_user_accounts(self, user_id: int, account_dicts: List[Dict[str, Any]]) -> int:
        _ensure_udp_loop_methods()
        eng = await self._ensure_engine()
        eng.IIIllllIlIIIl = AVNII_BIO
        await self.stop_user_workers(user_id)
        for acc in account_dicts:
            u = str(acc.get("uid", "")).strip()
            if u:
                self._clear_engine_state(user_id, u)

        squad_base = get_user_squad_base(user_id)
        by_region: Dict[str, List[Tuple[str, str, str, Any]]] = {}
        for acc in account_dicts:
            uid = str(acc.get("uid", "")).strip()
            pwd = str(acc.get("password", "")).strip()
            if not uid or not pwd:
                continue
            reg = str(acc.get("region", "")).strip() or str(self.bot.config.get("default_region", "BD"))
            reg_key = "IND" if reg.upper() == "IN" else reg.upper()
            clan = acc.get("clan_id")
            by_region.setdefault(reg_key, []).append((uid, pwd, reg, clan))

        valid: List[tuple] = []
        squad_slot_offset = 0
        for reg_accs in by_region.values():
            for i in range(0, len(reg_accs), 4):
                chunk = reg_accs[i : i + 4]
                for slot, (uid, pwd, reg, clan) in enumerate(chunk):
                    squad_id = eng.lIIlllll(uid, preferred_index=squad_base * 4 + squad_slot_offset * 4 + slot)
                    valid.append((uid, pwd, reg, clan, squad_id))
                squad_slot_offset += 1

        if not valid:
            return 0

        self._register_user_ids(user_id, account_dicts)
        self._set_paused_state(user_id, [uid for uid, *_ in valid], False)
        self.user_events[user_id] = []
        self.user_udp_issue.pop(user_id, None)

        user_map: Dict[str, asyncio.Task] = {}
        squad_groups: Dict[int, List[tuple]] = {}
        now = time.time()
        self.user_started_at[user_id] = now
        self.user_run_id[user_id] = str(time.time_ns())
        for uid, pwd, reg, clan, squad_id in valid:
            task = asyncio.create_task(
                eng.IIIllllIIllI(
                    uid,
                    pwd,
                    region_override=reg,
                    clan_override=clan,
                    squad_id=squad_id,
                )
            )
            user_map[uid] = task
            self.state.account_workers[uid] = task
            squad_groups.setdefault(squad_id, []).append((uid, pwd, reg, clan, squad_id))
            self._uid_to_squad[uid] = (user_id, squad_id)
            await asyncio.sleep(0.5)

        for sq_id in squad_groups:
            self._squad_last_active[(user_id, sq_id)] = time.time()
            self._squad_match_found_at.pop((user_id, sq_id), None)
        self.user_squads[user_id] = squad_groups
        self.user_workers[user_id] = user_map
        # Run a Discord-safe per-squad watchdog instead of main.py's eng.IIIIlIlIIl()
        # (which calls os.execv/os._exit and kills every user's workers).
        if not self.watchdog_task or self.watchdog_task.done():
            self.watchdog_task = asyncio.create_task(self._squad_watchdog_loop())

        squad_count = len({s for *_, s in valid})
        self.bot.enqueue_log("BOOT", f"User {user_id} launched {len(user_map)} bot(s) across {squad_count} Squad(s)")
        return len(user_map)

    async def _restart_squad(self, user_id: int, squad_id: int, members: List[tuple], reason: str) -> None:
        workers = self.user_workers.get(user_id)
        if not workers or not members:
            return
        eng = self.engine
        self.sync_user_stats(user_id)
        member_uids = [uid for uid, *_ in members]
        await self._stop_worker_tasks(user_id, {uid: workers.get(uid) for uid in member_uids})
        self._set_paused_state(user_id, member_uids, False)

        # Re-check user wasn't stopped while awaiting cancellation.
        if user_id not in self.user_workers:
            return

        now = time.time()
        self._squad_match_found_at.pop((user_id, squad_id), None)
        self._squad_last_active[(user_id, squad_id)] = now
        ev = f"[{time.strftime('%H:%M:%S')}] Requeued Squad-{squad_id} ({reason})"
        buf = self.user_events.setdefault(user_id, [])
        buf.append(ev)
        if len(buf) > 8:
            del buf[:-8]
        self.bot.enqueue_log("WATCHDOG", f"User {user_id} requeued Squad-{squad_id}: {reason}")

        for uid, pwd, reg, clan, sq_id in members:
            if user_id not in self.user_workers:
                return
            eng.lIIlllll(uid, preferred_index=sq_id * eng.IIlIIlllI)
            task = asyncio.create_task(
                eng.IIIllllIIllI(
                    uid,
                    pwd,
                    region_override=reg,
                    clan_override=clan,
                    squad_id=sq_id,
                )
            )
            self.user_workers[user_id][uid] = task
            self.state.account_workers[uid] = task
            self._uid_to_squad[uid] = (user_id, sq_id)
            await asyncio.sleep(0.5)

    async def _squad_watchdog_loop(self) -> None:
        """Mirror main.py.bak IIIIlIlIIl 60s grace / 90s no-match watchdog per squad."""
        try:
            while self.is_any_running():
                await asyncio.sleep(10.0)
                if self._engine is None:
                    continue
                eng = self._engine
                startup_grace = float(getattr(eng, "lIIlIllllIIIII", 60.0) or 60.0)
                no_match_timeout = float(getattr(eng, "IllIIIIlIl", 90.0) or 90.0)
                now = time.time()
                saved_by_user = {
                    u: {str(a.get("uid")): a for a in self.user_memory.get(u, {}).values()}
                    for u in list(self.user_workers.keys())
                }
                for user_id, sq_map in list(self.user_squads.items()):
                    workers = self.user_workers.get(user_id)
                    if not workers:
                        continue
                    started_at = self.user_started_at.get(user_id, now)
                    mem_map = saved_by_user.get(user_id, {})
                    for squad_id, members in list(sq_map.items()):
                        sk = (user_id, squad_id)
                        in_match = False
                        any_done = False
                        for uid, *_ in members:
                            w = workers.get(uid)
                            if w is None or w.done():
                                any_done = True
                            live, _ = self._resolve_live_account(uid, mem_map.get(uid, {"uid": uid}))
                            st_str = str((live or {}).get("status", "")).upper()
                            if st_str.startswith("IN_MATCH"):
                                in_match = True
                                break
                        if in_match:
                            self._squad_last_active[sk] = now
                            self._squad_match_found_at.pop(sk, None)
                            continue

                        found_at = self._squad_match_found_at.get(sk)
                        last_active = self._squad_last_active.get(sk, now)
                        if now - started_at < startup_grace and not any_done:
                            self._squad_last_active.setdefault(sk, now)
                            continue
                        reason = None
                        if any_done:
                            reason = "worker exited"
                        elif found_at is not None and (now - found_at) >= 35.0:
                            reason = "Match Found did not enter game within 35s"
                        elif (now - last_active) >= no_match_timeout:
                            reason = f"no match for {int(no_match_timeout)}s"

                        if reason:
                            await self._restart_squad(user_id, squad_id, members, reason)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.bot.enqueue_log("WARN", f"Squad watchdog error: {exc}")

    def _post_request_join_clan_sync(self, surl: str, headers: Dict[str, str], enc: bytes) -> Tuple[int, str]:
        eng = self.engine
        sess = eng.lllllIlIIlIlllII()
        try:
            resp = sess.post(
                f"{surl}/RequestJoinClan",
                headers=headers,
                data=enc,
                timeout=15,
                verify=False,
            )
            return resp.status_code, resp.text.strip().replace("\n", " ")[:120]
        finally:
            try:
                sess.close()
            except Exception:
                pass

    async def _join_single_clan_direct(
        self,
        uid: str,
        password: str,
        clan_id: str,
        region: str,
    ) -> Tuple[bool, str, Optional[str]]:
        """Log in directly on the active loop and POST /RequestJoinClan."""
        eng = await self._ensure_engine()
        try:
            ld = await asyncio.wait_for(
                eng.IIlIlllIlIllll(str(uid), str(password), region),
                timeout=25.0,
            )
        except asyncio.TimeoutError:
            return False, "login timed out (25s)", None
        if not isinstance(ld, dict) or not ld.get("token") or not ld.get("server_url"):
            return False, "login failed (check region or proxy)", None

        game_id = str(ld.get("account_id") or "").strip() or None
        surl = str(ld["server_url"]).rstrip("/")
        if not surl.startswith("http"):
            surl = "https://" + surl
        rel_ver = str(ld.get("release_version") or eng.RELEASE_VERSION)
        headers = eng.lllIlIIlIlIlllI(ld["token"], surl, rel_ver)
        pb = eng.llIIIlIIlllI({1: int(clan_id)})
        enc = bytes.fromhex(eng.IllIlIlIlIlI(pb.hex()))

        try:
            status_code, snippet = await asyncio.wait_for(
                asyncio.to_thread(self._post_request_join_clan_sync, surl, headers, enc),
                timeout=20.0,
            )
        except asyncio.TimeoutError:
            return False, "clan join request timed out (20s)", game_id
        if status_code == 200:
            return True, str(ld.get("nickname") or game_id or uid), game_id
        return False, f"HTTP {status_code} ({snippet or 'rejected'})", game_id

    async def join_clan_for_user(
        self,
        user_id: int,
        account_dicts: List[Dict[str, Any]],
        clan_id: str,
        progress_cb: Optional[Callable[[int, int, int, int], Any]] = None,
    ) -> Dict[str, Any]:
        if not account_dicts:
            return {
                "ok": True,
                "joined": 0,
                "total": 0,
                "clan_id": str(clan_id),
                "failed_uids": [],
                "errors": [],
            }
        await self._ensure_engine()
        default_reg = str(self.bot.config.get("default_region", "BD"))
        self.bot.enqueue_log("GUILD", f"[User {user_id}] Joining {len(account_dicts)} account(s) to clan {clan_id}...")
        target_copies = [dict(a) for a in account_dicts]
        total = len(target_copies)
        was_running = self.is_user_running(user_id)
        sem = asyncio.Semaphore(3)

        async def _one(acc: Dict[str, Any]) -> Tuple[Dict[str, Any], bool, str, Optional[str]]:
            async with sem:
                try:
                    ok, info, game_id = await asyncio.wait_for(
                        self._join_single_clan_direct(
                            str(acc["uid"]),
                            str(acc["password"]),
                            clan_id,
                            str(acc.get("region") or default_reg).upper(),
                        ),
                        timeout=45.0,
                    )
                except asyncio.TimeoutError:
                    ok, info, game_id = False, "timed out after 45s", None
                except BaseException as exc:
                    ok, info, game_id = False, str(exc), None
                return acc, ok, info, game_id

        results: List[Tuple[Dict[str, Any], bool, str, Optional[str]]] = []
        done_count = 0
        ok_so_far = 0
        fail_so_far = 0
        for coro in asyncio.as_completed([_one(acc) for acc in target_copies]):
            acc, ok, info, game_id = await coro
            results.append((acc, ok, info, game_id))
            done_count += 1
            if ok:
                ok_so_far += 1
            else:
                fail_so_far += 1
            if progress_cb and (done_count == total or done_count == 1 or done_count % 3 == 0):
                try:
                    maybe = progress_cb(done_count, total, ok_so_far, fail_so_far)
                    if asyncio.iscoroutine(maybe):
                        await maybe
                except BaseException:
                    pass
        joined = 0
        failed_auth_uids: Set[str] = set()
        failed_display: List[str] = []
        errors: List[str] = []
        for acc, ok, info, game_id in results:
            auth_uid = str(acc["uid"])
            if game_id:
                acc["account_id"] = game_id
                if not was_running and self._engine is not None:
                    self.state.accounts.pop(game_id, None)
            disp_uid = _game_uid(acc)
            if ok:
                joined += 1
                acc["clan_id"] = str(clan_id)
            else:
                failed_auth_uids.add(auth_uid)
                failed_display.append(disp_uid)
                msg = f"Guild join failed for {disp_uid}: {info}"
                self.bot.enqueue_log("WARN", msg)
                if len(errors) < 5:
                    errors.append(msg)

        updated = [
            a for a in target_copies
            if str(a["uid"]) not in failed_auth_uids or a.get("account_id")
        ]
        if updated:
            await asyncio.to_thread(save_user_accounts, user_id, updated)
            self.refresh_user_memory(user_id)
        return {
            "ok": True,
            "joined": joined,
            "total": len(target_copies),
            "clan_id": str(clan_id),
            "failed_uids": sorted(failed_display),
            "errors": errors,
        }

    def _create_accounts_sync(
        self,
        user_id: int,
        target_count: int,
        region: str,
        clan_id: Optional[str],
        progress_cb: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        def notify(text: str) -> None:
            if not progress_cb:
                return
            loop = _running_bot_loop(self.bot)
            if loop is not None:
                loop.call_soon_threadsafe(progress_cb, text)

        notify(f"Loading engine & version config for `{region}`...")
        eng = self.engine
        eng.IIIllllIlIIIl = AVNII_BIO

        started_at = time.time()
        vc = eng.llllIllI(region)
        if not vc:
            return {"ok": False, "error": f"Failed to fetch version config for {region}"}

        vc_list = [vc]
        if len(vc) >= 5 and "100067.connect.garena.com" in str(vc[3]):
            vc_list.append((vc[0], vc[1], vc[2], "https://ffmconnect.live.gop.garenanow.com", vc[4]))

        release_ver, game_ver = vc[0], vc[1]
        self.bot.enqueue_log(
            "CREATE",
            f"User {user_id} creating {target_count} accounts | region={region} | version={release_ver}/{game_ver}",
        )
        notify(f"Creating `{target_count}` account(s) on `{region}` (`{release_ver}`/`{game_ver}`)...")

        accounts: List[Dict[str, Any]] = []
        lock = threading.Lock()
        done_evt = threading.Event()
        rl_state: Dict[str, Any] = {
            "fails": 0,
            "cooldown_until": 0.0,
            "rl_rounds": 0,
            "vc_idx": 0,
            "last_error": "",
            "rate_limited": False,
        }

        # Capture non-200 HTTP reasons during account creation for clear diagnostics
        req_mod = eng.lIlIIIll
        orig_session_post = req_mod.Session.post

        def diag_post(sess, url, *args, **kwargs):
            resp = orig_session_post(sess, url, *args, **kwargs)
            if resp.status_code != 200:
                short_url = str(url).split("?")[0]
                snippet = resp.text[:120].strip().replace("\n", " ")
                msg = f"HTTP {resp.status_code} on {short_url}"
                if snippet:
                    msg += f" ({snippet})"
                with lock:
                    rl_state["last_error"] = msg
                print(f"[CREATE-DIAG] {msg}")
            return resp

        req_mod.Session.post = diag_post

        def worker() -> None:
            while not done_evt.is_set():
                with lock:
                    if len(accounts) >= target_count:
                        done_evt.set()
                        return
                    wait_sec = rl_state["cooldown_until"] - time.time()
                    cur_vc = vc_list[rl_state["vc_idx"]]
                if wait_sec > 0:
                    time.sleep(min(wait_sec, 1.0))
                    continue

                try:
                    eng.IIIllllIlIIIl = AVNII_BIO
                    res = eng.lllIIl(region=region, vc=cur_vc)
                except Exception as exc:
                    with lock:
                        rl_state["last_error"] = f"{type(exc).__name__}: {exc}"
                        rl_state["fails"] += 1
                        print(f"[CREATE-ERR] {rl_state['last_error']}")
                        if rl_state["fails"] >= 8 and not accounts:
                            done_evt.set()
                            return
                        if rl_state["fails"] >= 16:
                            done_evt.set()
                            return
                    time.sleep(0.5)
                    continue

                if isinstance(res, dict):
                    res["owner_discord_id"] = str(user_id)
                    res["bio"] = AVNII_BIO
                    with lock:
                        rl_state["fails"] = 0
                        rl_state["rl_rounds"] = 0
                        if len(accounts) >= target_count:
                            done_evt.set()
                            return
                        accounts.append(res)
                        cnt = len(accounts)
                        self.bot.enqueue_log(
                            "CREATE",
                            f"[User {user_id}] [{cnt}/{target_count}] {res.get('name')} | UID:{_game_uid(res)}",
                        )
                        notify(f"Creating `{region}` accounts: **{cnt}/{target_count}** created...")
                        if cnt >= target_count:
                            done_evt.set()
                            return
                    time.sleep(0.8)
                elif res == "RATE_LIMIT":
                    with lock:
                        rl_state["rate_limited"] = True
                        if rl_state["vc_idx"] + 1 < len(vc_list):
                            rl_state["vc_idx"] += 1
                            alt_host = vc_list[rl_state["vc_idx"]][3]
                            self.bot.enqueue_log("WARN", f"HTTP 429 on primary host, switching to {alt_host}")
                            notify(f"Primary host rate-limited (429), retrying with `{alt_host}`...")
                            continue
                        now = time.time()
                        if now >= rl_state["cooldown_until"]:
                            rl_state["rl_rounds"] += 1
                            delay = min(10 * rl_state["rl_rounds"], 30)
                            rl_state["cooldown_until"] = now + delay
                            self.bot.enqueue_log("WARN", f"Rate limited by server, cooling down {delay}s")
                            notify(f"Rate limited by Garena (429), waiting {delay}s ({len(accounts)}/{target_count})...")
                            if rl_state["rl_rounds"] >= 2 and not accounts:
                                if not rl_state["last_error"]:
                                    rl_state["last_error"] = "HTTP 429 rate limit on Garena guest:register"
                                done_evt.set()
                                return
                else:
                    with lock:
                        rl_state["fails"] += 1
                        max_fails = 8 if not accounts else 16
                        if rl_state["fails"] >= max_fails:
                            done_evt.set()
                            return
                    time.sleep(0.5)

        try:
            threads = [threading.Thread(target=worker, daemon=True) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        finally:
            req_mod.Session.post = orig_session_post

        accounts = accounts[:target_count]
        if not accounts:
            detail = rl_state["last_error"] or "No verified accounts returned by Garena endpoints."
            if "BR_FFI_BLOCKED_IND_REGION_LOGIN" in detail:
                detail += " — Try creating with region `IND` instead of `BD` from this server IP."
            elif "429" in detail or rl_state["rate_limited"]:
                detail += " — Render's shared cloud IP is rate-limited by Garena. Set a `PROXY_URL` env var in Render or run `discord_bot.py` on your own IP/Termux."
            elif "HTTP 403" in detail:
                detail += " — Garena/DataDome blocked this cloud server IP."
            return {"ok": False, "error": detail}

        added, total_saved = save_user_accounts(user_id, accounts)
        self.refresh_user_memory(user_id)
        return {
            "ok": True,
            "accounts": accounts,
            "added": added,
            "total_saved": total_saved,
            "joined": 0,
            "join_errors": [],
            "clan_id": clan_id,
            "region": region,
            "elapsed": time.time() - started_at,
            "bio": AVNII_BIO,
        }

    async def create_accounts_for_user(
        self,
        user_id: int,
        squads: int,
        region: str,
        clan_id: Optional[str],
        progress_cb: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        self.user_creating.add(user_id)
        try:
            res = await asyncio.to_thread(
                self._create_accounts_sync, user_id, squads * 4, region, None, progress_cb
            )
            if not res.get("ok"):
                return res
            if clan_id:
                if progress_cb:
                    progress_cb(f"Created {len(res['accounts'])} account(s). Joining clan `{clan_id}`...")
                join_res = await self.join_clan_for_user(user_id, res["accounts"], clan_id)
                res["joined"] = join_res["joined"]
                res["join_errors"] = join_res["errors"]
                res["clan_id"] = clan_id
                owned_auth = {str(a["uid"]) for a in res["accounts"]}
                refreshed = await asyncio.to_thread(self.refresh_user_memory, user_id)
                updated_accs = [a for a in refreshed if str(a.get("uid")) in owned_auth]
                if updated_accs:
                    res["accounts"] = updated_accs
            return res
        finally:
            self.user_creating.discard(user_id)


class AvniiDiscordBot(discord.Client):
    """Avnii Discord bot wrapping the Free Fire glory & squad engine with per-user isolation."""

    def __init__(self, config: Dict[str, Any]) -> None:
        intents = discord.Intents.default()
        super().__init__(intents=intents)
        self.tree = app_commands.CommandTree(self)
        self.config = config
        self.controller = EngineController(self)
        self.log_queue: asyncio.Queue[str] = asyncio.Queue(maxsize=300)
        self._web_runner: Optional[web.AppRunner] = None

    async def _start_health_server(self) -> None:
        port_raw = os.environ.get("PORT", "").strip()
        if not port_raw:
            return
        port = int(port_raw)

        async def health(_request: web.Request) -> web.Response:
            return web.json_response({
                "status": "ok",
                "service": "Avnii Project",
                "ready": self.is_ready(),
                "active_users": len(self.controller.user_workers),
            })

        app = web.Application()
        app.router.add_get("/", health)
        app.router.add_get("/health", health)
        self._web_runner = web.AppRunner(app)
        await self._web_runner.setup()
        site = web.TCPSite(self._web_runner, "0.0.0.0", port)
        await site.start()
        print(f"[HTTP] Health server listening on 0.0.0.0:{port}")

    def is_admin(self, interaction: discord.Interaction) -> bool:
        allowed = [int(x) for x in self.config.get("allowed_user_ids", []) if str(x).isdigit()]
        if allowed and interaction.user.id in allowed:
            return True
        if interaction.guild and isinstance(interaction.user, discord.Member):
            return interaction.user.guild_permissions.administrator
        return False

    def enqueue_log(self, level: str, message: str) -> None:
        clean_msg = _sanitize_discord_log(message)
        if not clean_msg:
            return
        ts = time.strftime("%H:%M:%S")
        line = f"[{ts}] [{level}] {clean_msg}"
        if self.log_queue.full():
            try:
                self.log_queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            self.log_queue.put_nowait(line)
        except asyncio.QueueFull:
            pass

    async def _preload_engine_bg(self) -> None:
        try:
            await asyncio.to_thread(lambda: self.controller.engine)
            print("[ENGINE] main.py loaded and ready.")
        except BaseException as exc:
            print(f"[ENGINE] Preload failed: {exc}")

    async def setup_hook(self) -> None:
        _ensure_udp_loop_methods()
        await self._start_health_server()
        loaded = await asyncio.to_thread(self.controller.preload_memory)
        print(f"[MEMORY] Preloaded {loaded} account(s) across {len(self.controller.user_memory)} user(s).")
        asyncio.create_task(self._preload_engine_bg())
        self.flush_logs_task.start()
        self.sync_memory_task.start()
        self.progress_summary_task.start()
        guild_id = int(self.config.get("guild_id") or 0)
        if guild_id:
            guild = discord.Object(id=guild_id)
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()

    async def on_ready(self) -> None:
        print(f"[DISCORD] Logged in as {self.user} (ID: {self.user.id})")
        ch_id = int(self.config.get("log_channel_id") or 0)
        if ch_id:
            ch = self.get_channel(ch_id)
            if isinstance(ch, discord.abc.Messageable):
                embed = discord.Embed(
                    title="Avnii Project Bot Online",
                    description=(
                        "Every user can create, store in memory, manage, and delete their own private accounts.\n"
                        "Commands: `/create`, `/joinclan`, `/clashsquad`, `/start`, `/status`, `/stop`, `/accounts`, `/delete`"
                    ),
                    color=discord.Color.teal(),
                )
                await ch.send(embed=embed)

    @tasks.loop(seconds=3.0)
    async def flush_logs_task(self) -> None:
        ch_id = int(self.config.get("log_channel_id") or 0)
        if not ch_id or self.log_queue.empty():
            return
        ch = self.get_channel(ch_id)
        if not isinstance(ch, discord.abc.Messageable):
            return

        batch: List[str] = []
        total_len = 0
        while not self.log_queue.empty():
            line = self.log_queue.get_nowait()
            if total_len + len(line) + 1 > 1850:
                await ch.send(f"```text\n{chr(10).join(batch)}\n```")
                batch = [line]
                total_len = len(line)
            else:
                batch.append(line)
                total_len += len(line) + 1
        if batch:
            await ch.send(f"```text\n{chr(10).join(batch)}\n```")

    @tasks.loop(seconds=60.0)
    async def sync_memory_task(self) -> None:
        if self.controller.is_any_running():
            await asyncio.to_thread(self.controller.sync_all_stats)

    @tasks.loop(minutes=5.0)
    async def progress_summary_task(self) -> None:
        ch_id = int(self.config.get("log_channel_id") or 0)
        if not ch_id or not self.controller.is_any_running():
            return
        ch = self.get_channel(ch_id)
        if not isinstance(ch, discord.abc.Messageable):
            return
        st = self.controller.state
        if (
            st.total_matches == self.controller.last_match_report
            and st.total_exp_gained == self.controller.last_exp_report
        ):
            return
        self.controller.last_match_report = st.total_matches
        self.controller.last_exp_report = st.total_exp_gained
        embed = discord.Embed(
            title="Periodic Glory & Match Summary",
            color=discord.Color.teal(),
            timestamp=discord.utils.utcnow(),
        )
        embed.add_field(name="Active Users", value=str(len(self.controller.user_workers)), inline=True)
        embed.add_field(name="Total Active Bots", value=str(len(st.account_workers)), inline=True)
        embed.add_field(name="Matches Started / Done", value=f"{st.matches_started} / {st.total_matches}", inline=True)
        embed.add_field(name="Total EXP Gained", value=f"+{st.total_exp_gained}", inline=True)
        await ch.send(embed=embed)

    async def close(self) -> None:
        await self.controller.stop_all_workers()
        if self._web_runner is not None:
            await self._web_runner.cleanup()
            self._web_runner = None
        await super().close()

    @flush_logs_task.before_loop
    @sync_memory_task.before_loop
    @progress_summary_task.before_loop
    async def _wait_ready(self) -> None:
        await self.wait_until_ready()

    def build_user_status_embed(self, user_id: int) -> discord.Embed:
        self.controller.sync_user_stats(user_id)
        saved = self.controller.refresh_user_memory(user_id)
        running = self.controller.is_user_running(user_id)
        creating = user_id in self.controller.user_creating
        color = discord.Color.green() if running else discord.Color.orange()
        embed = discord.Embed(
            title="Your Private Squad & Memory Status",
            color=color,
            timestamp=discord.utils.utcnow(),
        )

        active_workers = self.controller.user_workers.get(user_id, {})
        if not saved and not active_workers:
            embed.description = (
                "No accounts in your memory yet. Use `/create` to generate your own accounts."
            )
            return embed

        st = self.controller.state if self.controller._engine is not None else None
        online = 0
        in_match = 0
        preview_lines: List[str] = []
        total_matches = 0
        total_exp = 0

        for acc in saved:
            uid = str(acc.get("uid"))
            disp_uid = _game_uid(acc)
            live, _ = self.controller._resolve_live_account(uid, acc) if (st and running) else (None, None)
            status = str(live.get("status") if live else acc.get("last_status", "SAVED"))
            up = status.upper()
            is_match = up.startswith("IN_MATCH")
            if running and (up in ("ONLINE", "SEARCHING", "IN_MATCH") or is_match):
                online += 1
            if running and is_match:
                in_match += 1
            m_count = int(acc.get("total_matches", 0))
            e_count = int(acc.get("total_exp_gained", 0))
            total_matches += m_count
            total_exp += e_count
            if len(preview_lines) < 15:
                preview_lines.append(
                    f"• `{disp_uid}` | {acc.get('name', '?')} | {status} | M:{m_count} | +EXP:{e_count}"
                )

        if len(saved) > 15:
            preview_lines.append(f"... and {len(saved) - 15} more account(s)")

        started_at = self.controller.user_started_at.get(user_id)
        uptime_str = _format_uptime(time.time() - started_at) if running and started_at else "0s"

        embed.add_field(name="State", value="Creating" if creating else ("Running" if running else "Stopped"), inline=True)
        embed.add_field(name="Uptime", value=uptime_str, inline=True)
        embed.add_field(name="Your Workers", value=f"{len(active_workers)} active ({online} online, {in_match} in match)", inline=True)
        embed.add_field(name="Saved in Memory", value=f"{len(saved)} account(s)", inline=True)
        embed.add_field(name="Lifetime Matches / EXP", value=f"{total_matches} / +{total_exp}", inline=True)
        if preview_lines:
            embed.add_field(name="Your Accounts", value="\n".join(preview_lines)[:1024], inline=False)
        if running:
            events = self.controller.user_events.get(user_id, [])
            udp_issue = self.controller.user_udp_issue.get(user_id)
            if udp_issue:
                embed.add_field(
                    name="UDP / Match Warning",
                    value=(
                        f"Last error: `{udp_issue}`\n"
                        "Matchmaking uses TCP (`PROXY_URL` works), but matches use raw UDP (`SOCK_DGRAM`). "
                        "Free cloud hosts like Render often drop outbound UDP — run `discord_bot.py` locally or on Termux if this repeats."
                    )[:1024],
                    inline=False,
                )
            elif events and in_match == 0:
                embed.add_field(
                    name="Live Match Activity",
                    value="\n".join(events[-5:])[:1024],
                    inline=False,
                )
        return embed


def _parse_clan_id(clan_id: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """Return (clean_clan_id, error_message). Valid numeric IDs exclude '0'."""
    if clan_id is None:
        return None, None
    cleaned = clan_id.strip()
    if not cleaned:
        return None, None
    if not cleaned.isdigit() or cleaned == "0":
        return None, "`clan_id` must be a valid non-zero numeric Guild/Clan ID."
    return cleaned, None


def register_commands(bot: AvniiDiscordBot) -> None:
    squad_choices = [
        app_commands.Choice(name="1 Squad (4 accounts)", value=1),
        app_commands.Choice(name="2 Squads (8 accounts)", value=2),
        app_commands.Choice(name="3 Squads (12 accounts)", value=3),
        app_commands.Choice(name="4 Squads (16 accounts)", value=4),
        app_commands.Choice(name="5 Squads (20 accounts)", value=5),
    ]
    region_choices = [
        app_commands.Choice(name="Bangladesh (BD)", value="BD"),
        app_commands.Choice(name="India (IND)", value="IND"),
    ]

    @bot.tree.command(name="create", description="Create 1 to 5 Clash Squads (4–20 private accounts saved to your memory)")
    @app_commands.describe(
        squads="Number of 4-bot Clash Squads (1 to 5)",
        region="Server region (BD or IND)",
        clan_id="Optional numeric Guild/Clan ID to auto-join",
        auto_start="Automatically start your bots after creation",
    )
    @app_commands.choices(squads=squad_choices, region=region_choices)
    async def create_cmd(
        interaction: discord.Interaction,
        squads: app_commands.Choice[int],
        region: Optional[app_commands.Choice[str]] = None,
        clan_id: Optional[str] = None,
        auto_start: bool = True,
    ) -> None:
        uid = interaction.user.id
        if uid in bot.controller.user_creating:
            await interaction.response.send_message("Your account creation job is already running.", ephemeral=True)
            return
        clean_clan, clan_err = _parse_clan_id(clan_id)
        if clan_err:
            await interaction.response.send_message(clan_err, ephemeral=True)
            return

        reg_val = region.value if region else str(bot.config.get("default_region", "BD"))

        await interaction.response.defer(ephemeral=True, thinking=True)
        last_edit = 0.0

        async def _safe_edit(text: str) -> None:
            try:
                await interaction.edit_original_response(content=text)
            except Exception:
                pass

        def progress_cb(status_text: str) -> None:
            nonlocal last_edit
            now = time.time()
            if now - last_edit < 2.5:
                return
            last_edit = now
            asyncio.create_task(_safe_edit(status_text))

        try:
            await interaction.edit_original_response(
                content=f"Starting account creation ({squads.value * 4} accounts, region `{reg_val}`)..."
            )
            res = await bot.controller.create_accounts_for_user(
                uid, squads.value, reg_val, clean_clan, progress_cb=progress_cb
            )
            if not res.get("ok"):
                await interaction.edit_original_response(
                    content=f"Creation failed: {res.get('error')}", embed=None
                )
                return

            accs = res["accounts"]
            launched = 0
            if auto_start:
                await interaction.edit_original_response(
                    content=f"Created {len(accs)} account(s). Launching squad workers..."
                )
                launched = await bot.controller.start_user_accounts(uid, accs)

            embed = discord.Embed(title="Your Private Accounts Created", color=discord.Color.green())
            embed.add_field(name="Region", value=res["region"], inline=True)
            embed.add_field(name="Created", value=f"{len(accs)} accounts ({squads.value} squad(s))", inline=True)
            embed.add_field(name="Time Taken", value=f"{res['elapsed']:.1f}s", inline=True)
            if clean_clan:
                embed.add_field(name="Guild Joined", value=f"{res['joined']}/{len(accs)} (`{clean_clan}`)", inline=True)
                if res.get("join_errors"):
                    embed.add_field(name="Guild Join Details", value="\n".join(res["join_errors"])[:1024], inline=False)
            embed.add_field(name="Your Memory Total", value=f"{res['total_saved']} (+{res['added']} new)", inline=True)
            if auto_start:
                embed.add_field(name="Your Workers Launched", value=str(launched), inline=True)

            lines = [f"• `{_game_uid(a)}` — {a.get('name', '?')}" for a in accs[:15]]
            if len(accs) > 15:
                lines.append(f"... and {len(accs) - 15} more")
            embed.add_field(name="Your In-Game UIDs", value="\n".join(lines)[:1024], inline=False)
            await interaction.edit_original_response(content=None, embed=embed)
        except BaseException as exc:
            print(f"[DISCORD] /create error for {uid}: {exc}")
            try:
                await interaction.edit_original_response(content=f"Creation error: {exc}", embed=None)
            except Exception:
                pass

    @bot.tree.command(name="start", description="Load your saved memory and start only your squad bots")
    async def start_cmd(interaction: discord.Interaction) -> None:
        uid = interaction.user.id
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            saved = await asyncio.to_thread(bot.controller.refresh_user_memory, uid)
            if not saved:
                await interaction.edit_original_response(content="You have no saved accounts in memory yet. Use `/create` first.")
                return
            launched = await bot.controller.start_user_accounts(uid, saved)
            squads = (launched + 3) // 4
            embed = discord.Embed(
                title="Your Squads Launched",
                description=f"Started **{launched}** of your bot(s) across **{squads}** Clash Squad(s).",
                color=discord.Color.green(),
            )
            await interaction.edit_original_response(content=None, embed=embed)
        except BaseException as exc:
            await interaction.edit_original_response(content=f"Start error: {exc}", embed=None)

    @bot.tree.command(name="joinclan", description="Make your saved accounts join a Guild/Clan ID")
    @app_commands.describe(
        clan_id="Numeric Guild/Clan ID to join",
        target="Optional UID(s) separated by commas/spaces (defaults to ALL saved accounts)",
    )
    async def joinclan_cmd(
        interaction: discord.Interaction,
        clan_id: str,
        target: Optional[str] = None,
    ) -> None:
        uid = interaction.user.id
        clean_clan, clan_err = _parse_clan_id(clan_id)
        if clan_err or not clean_clan:
            await interaction.response.send_message(
                clan_err or "Provide a valid numeric `clan_id`.",
                ephemeral=True,
            )
            return

        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            saved = await asyncio.to_thread(bot.controller.refresh_user_memory, uid)
            if not saved:
                await interaction.edit_original_response(
                    content="You have no saved accounts in memory yet. Use `/create` first."
                )
                return

            selected = saved
            missing_uids: List[str] = []
            if target and target.strip() and target.strip().upper() != "ALL":
                selected, missing_uids = _match_user_accounts(saved, target)
                if not selected:
                    await interaction.edit_original_response(
                        content="None of those UIDs exist in your private memory."
                    )
                    return

            await interaction.edit_original_response(
                content=f"Joining **{len(selected)}** account(s) to clan `{clean_clan}` (loading engine if needed)..."
            )

            async def _on_join_progress(done_n: int, total_n: int, ok_n: int, fail_n: int) -> None:
                await interaction.edit_original_response(
                    content=(
                        f"Joining clan `{clean_clan}`: **{done_n}/{total_n}** checked "
                        f"(`{ok_n}` joined, `{fail_n}` failed)..."
                    )
                )

            res = await bot.controller.join_clan_for_user(
                uid,
                selected,
                clean_clan,
                progress_cb=_on_join_progress,
            )
            joined = res["joined"]
            total = res["total"]
            color = discord.Color.green() if joined == total else (
                discord.Color.orange() if joined > 0 else discord.Color.red()
            )
            embed = discord.Embed(title="Clan Join Result", color=color)
            embed.add_field(name="Clan ID", value=f"`{clean_clan}`", inline=True)
            embed.add_field(name="Joined", value=f"{joined}/{total}", inline=True)
            if missing_uids:
                embed.add_field(
                    name="Skipped (Not Yours)",
                    value=", ".join(f"`{u}`" for u in missing_uids[:10])[:1024],
                    inline=False,
                )
            if res["failed_uids"]:
                fail_text = ", ".join(f"`{u}`" for u in res["failed_uids"][:10])
                if len(res["failed_uids"]) > 10:
                    fail_text += f" ... (+{len(res['failed_uids']) - 10} more)"
                embed.add_field(name="Failed UIDs", value=fail_text[:1024], inline=False)
            if res["errors"]:
                embed.add_field(name="Details", value="\n".join(res["errors"])[:1024], inline=False)
            if joined > 0:
                embed.set_footer(text="Saved to memory. Run /clashsquad or /start if bots need restarting with this clan.")
            await interaction.edit_original_response(content=None, embed=embed)
        except BaseException as exc:
            await interaction.edit_original_response(content=f"Join clan error: {exc}", embed=None)

    @bot.tree.command(name="clashsquad", description="Launch your saved accounts to play Clash Squad matches")
    @app_commands.describe(
        squads="Number of 4-bot Clash Squads to play (defaults to all saved accounts)",
        region="Optional filter: play only BD or IND accounts",
        clan_id="Optional numeric Guild/Clan ID to join before starting Clash Squad",
    )
    @app_commands.choices(squads=squad_choices, region=region_choices)
    async def clashsquad_cmd(
        interaction: discord.Interaction,
        squads: Optional[app_commands.Choice[int]] = None,
        region: Optional[app_commands.Choice[str]] = None,
        clan_id: Optional[str] = None,
    ) -> None:
        uid = interaction.user.id
        clean_clan, clan_err = _parse_clan_id(clan_id)
        if clan_err:
            await interaction.response.send_message(clan_err, ephemeral=True)
            return

        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            saved = await asyncio.to_thread(bot.controller.refresh_user_memory, uid)
            if not saved:
                await interaction.edit_original_response(
                    content="You have no saved accounts in memory yet. Use `/create` first."
                )
                return

            selected = list(saved)
            if region:
                reg_target = region.value.upper()
                selected = [
                    a for a in selected
                    if str(a.get("region", "")).upper() in (
                        ("IND", "IN") if reg_target == "IND" else (reg_target,)
                    )
                ]
                if not selected:
                    await interaction.edit_original_response(
                        content=f"You have no saved accounts for region `{reg_target}`."
                    )
                    return

            if squads:
                selected = selected[: squads.value * 4]

            join_res: Optional[Dict[str, Any]] = None
            if clean_clan:
                await interaction.edit_original_response(
                    content=f"Joining {len(selected)} account(s) to clan `{clean_clan}` before Clash Squad..."
                )
                join_res = await bot.controller.join_clan_for_user(uid, selected, clean_clan)
                selected = [
                    a for a in await asyncio.to_thread(bot.controller.refresh_user_memory, uid)
                    if str(a.get("uid")) in {str(x.get("uid")) for x in selected}
                ] or selected

            await interaction.edit_original_response(
                content=f"Launching **{len(selected)}** bot(s) into Clash Squad..."
            )
            launched = await bot.controller.start_user_accounts(uid, selected)
            squad_count = (launched + 3) // 4
            clans = sorted({str(a.get("clan_id", "")).strip() for a in selected if str(a.get("clan_id", "")).strip()})

            embed = discord.Embed(
                title="Clash Squad Launched",
                description=(
                    f"Started **{launched}** bot(s) across **{squad_count}** Clash Squad(s).\n"
                    "Bots are logging in, forming 4-player teams, and queueing Clash Squad matches."
                ),
                color=discord.Color.green(),
            )
            embed.add_field(name="Mode", value="Clash Squad", inline=True)
            embed.add_field(name="Region Filter", value=region.value if region else "All Saved", inline=True)
            if join_res is not None:
                embed.add_field(
                    name="Clan Joined",
                    value=f"{join_res['joined']}/{join_res['total']} (`{clean_clan}`)",
                    inline=True,
                )
            elif clans:
                embed.add_field(name="Active Clan(s)", value=", ".join(f"`{c}`" for c in clans[:5]), inline=True)
            embed.set_footer(text="Use /status to watch live match & EXP progress, or /stop to stop.")
            await interaction.edit_original_response(content=None, embed=embed)
        except BaseException as exc:
            await interaction.edit_original_response(content=f"Clash Squad error: {exc}", embed=None)

    @bot.tree.command(name="stop", description="Stop only your running squad bot workers")
    async def stop_cmd(interaction: discord.Interaction) -> None:
        uid = interaction.user.id
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            cancelled = await bot.controller.stop_user_workers(uid)
            await interaction.edit_original_response(
                content=f"Stopped your bot workers ({cancelled} task(s) cancelled). Your accounts remain saved in memory."
            )
        except BaseException as exc:
            await interaction.edit_original_response(content=f"Stop error: {exc}")

    @bot.tree.command(name="status", description="Show live status and memory stats for only your own bots")
    async def status_cmd(interaction: discord.Interaction) -> None:
        await interaction.response.send_message(
            embed=bot.build_user_status_embed(interaction.user.id),
            ephemeral=True,
        )

    @bot.tree.command(name="accounts", description="View all accounts stored in your private memory")
    async def accounts_cmd(interaction: discord.Interaction) -> None:
        saved = await asyncio.to_thread(bot.controller.refresh_user_memory, interaction.user.id)
        if not saved:
            await interaction.response.send_message("Your memory is empty. Use `/create` first.", ephemeral=True)
            return
        bd = sum(1 for a in saved if str(a.get("region", "")).upper() == "BD")
        ind = sum(1 for a in saved if str(a.get("region", "")).upper() in ("IND", "IN"))
        total_matches = sum(int(a.get("total_matches", 0)) for a in saved)
        total_exp = sum(int(a.get("total_exp_gained", 0)) for a in saved)

        embed = discord.Embed(title="Your Private Account Memory", color=discord.Color.blurple())
        embed.add_field(name="Total Saved", value=str(len(saved)), inline=True)
        embed.add_field(name="Squads", value=str((len(saved) + 3) // 4), inline=True)
        embed.add_field(name="Regions", value=f"BD: {bd} | IND: {ind}", inline=True)
        embed.add_field(name="Lifetime Matches / EXP", value=f"{total_matches} / +{total_exp}", inline=True)

        preview = [
            f"• `{_game_uid(a)}` — {a.get('name', '?')} ({a.get('region', '?')}) | M:{a.get('total_matches', 0)} | +EXP:{a.get('total_exp_gained', 0)}"
            for a in saved[-15:]
        ]
        if len(saved) > 15:
            preview.insert(0, f"... showing latest 15 of {len(saved)} accounts:")
        embed.add_field(name="Stored Accounts", value="\n".join(preview)[:1024], inline=False)
        await interaction.response.send_message(embed=embed, ephemeral=True)

    @bot.tree.command(name="delete", description="Delete one, multiple, or ALL accounts from your private memory")
    @app_commands.describe(
        target="UID(s) separated by commas/spaces, or type ALL to delete all of your accounts"
    )
    async def delete_cmd(interaction: discord.Interaction, target: str) -> None:
        user_id = interaction.user.id
        cleaned = target.strip()
        if not cleaned:
            await interaction.response.send_message(
                "Provide a UID (or comma-separated UIDs), or `ALL` to delete all your accounts.",
                ephemeral=True,
            )
            return

        await interaction.response.defer(ephemeral=True, thinking=True)
        saved = await asyncio.to_thread(bot.controller.refresh_user_memory, user_id)
        if not saved:
            await interaction.followup.send("You have no saved accounts to delete.", ephemeral=True)
            return

        owned_uids = {str(a["uid"]) for a in saved}
        if cleaned.upper() == "ALL":
            await bot.controller.stop_specific_user_workers(user_id, owned_uids)
            deleted, remaining = await asyncio.to_thread(delete_user_accounts, user_id, None)
            bot.controller.refresh_user_memory(user_id)
            await interaction.followup.send(
                f"Deleted all **{deleted}** account(s) from your private memory. Remaining: **{remaining}**.",
                ephemeral=True,
            )
            return

        matched_accs, not_found = _match_user_accounts(saved, cleaned)
        if not matched_accs:
            await interaction.followup.send(
                "None of those UIDs exist in your private memory. (You can only delete your own accounts.)",
                ephemeral=True,
            )
            return

        matched_auth = {str(a["uid"]) for a in matched_accs}
        matched_disp = sorted(_game_uid(a) for a in matched_accs)
        await bot.controller.stop_specific_user_workers(user_id, matched_auth)
        deleted, remaining = await asyncio.to_thread(delete_user_accounts, user_id, matched_auth)
        bot.controller.refresh_user_memory(user_id)
        msg = f"Deleted **{deleted}** account(s): {', '.join(f'`{u}`' for u in matched_disp)}. Remaining in memory: **{remaining}**."
        if not_found:
            msg += f"\nNot found in your accounts: {', '.join(f'`{u}`' for u in not_found)}."
        await interaction.followup.send(msg, ephemeral=True)

    @bot.tree.command(name="setlogchannel", description="(Admin) Set the Discord channel for live engine logs")
    @app_commands.describe(channel="Channel for live logs (defaults to current channel)")
    async def setlogchannel_cmd(
        interaction: discord.Interaction,
        channel: Optional[discord.TextChannel] = None,
    ) -> None:
        if not bot.is_admin(interaction):
            await interaction.response.send_message(
                "Only server Administrators (or `allowed_user_ids` in `config.json`) can set the log channel.",
                ephemeral=True,
            )
            return
        target = channel or interaction.channel
        if not target:
            await interaction.response.send_message("Could not resolve a target channel.", ephemeral=True)
            return
        bot.config["log_channel_id"] = target.id
        save_config(bot.config)
        await interaction.response.send_message(f"Live log channel set to <#{target.id}> (`{target.id}`).", ephemeral=True)

    @bot.tree.error
    async def on_app_command_error(
        interaction: discord.Interaction,
        error: app_commands.AppCommandError,
    ) -> None:
        msg = f"Command failed: `{error}`"
        try:
            if interaction.response.is_done():
                await interaction.followup.send(msg, ephemeral=True)
            else:
                await interaction.response.send_message(msg, ephemeral=True)
        except BaseException:
            pass
        bot.enqueue_log("ERROR", f"Slash command error ({getattr(interaction.command, 'name', '?')}): {error}")


def run() -> None:
    _ensure_udp_loop_methods()
    cfg = load_config()
    token = str(cfg.get("discord_token", "")).strip()
    if not token or token == "YOUR_DISCORD_BOT_TOKEN":
        print(
            "[ERROR] Discord bot token is not set.\n"
            f"Please set 'discord_token' in {CONFIG_PATH} or set the DISCORD_TOKEN environment variable."
        )
        raise SystemExit(1)

    bot = AvniiDiscordBot(cfg)
    register_commands(bot)
    bot.run(token)


AvniDiscordBot = AvniiDiscordBot


if __name__ == "__main__":
    run()
