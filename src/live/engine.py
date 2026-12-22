"""`LiveEngine`: the worker process's brain. Owns the tick store, the market
data feeds, one broker adapter per (account, mode), one runner per active
deployment, and the browser WebSocket fan-out.

Startup: connect the platform feed (or defer to the first per-user feed),
load the contract master, restore every deployment that is scheduled /
running / paused in the DB, then run three background loops:
  * broadcast -- every second, push a snapshot to the users whose runners
    changed (or whose legs have live quotes);
  * scan      -- every 30 s, start deployments the API created while the
    worker was unreachable;
  * housekeeping -- drop finished runners from memory after the session.
"""
from src.core.modules import asyncio, time, orjson, datetime, date, timedelta, WebSocket, Optional
from src.core import config
from src.core.logger import get_logger
from src.core.constant import PRO_CLIENT_PLACEHOLDER, RESTORE_WAIT_SECS, RESTART_REASON, BROKER_DISCONNECT_SECS
from src.live import deployment_store as store
from src.live.deployment_store import DbWriter
from src.live.feed import TickStore, XTSMarketFeed, Key
from src.live.brokers import Broker, XTSBroker, PaperBroker
from src.live.instrument_master import InstrumentMaster
from src.live.broker_store import BrokerAccountService
from src.live.runner import DeploymentRunner, TERMINAL_STATUSES
from src.live.execution import ExecutionSettings
from src.live.xts_client import SEG_BSECM, XTSError, MARKETDATA_PATH
from src.live.timeutil import today_ist, now_ist, parse_hms, secs_now, is_trading_day, next_trading_day

logger = get_logger(__name__)


def _needs_restore(dep: dict) -> bool:
    """Only a deployment still waiting for its FIRST entry starts fresh. A hold whose restart
    is scheduled ("restart scheduled at ...") is `scheduled` too but already has a position:
    it must be restored, never entered again."""
    return dep["status"] != "scheduled" or str(dep.get("status_reason") or "").startswith(RESTART_REASON)


def _connection_hours() -> bool:
    """Broker sockets and the keep-alive ping run only on a trading day, from the daily
    session reset time (LIVE_SESSION_RESET_TIME) to BROKER_DISCONNECT_SECS."""
    return is_trading_day(today_ist()) and parse_hms(config.LIVE_SESSION_RESET_TIME) <= secs_now() < BROKER_DISCONNECT_SECS


def _restart_at(body: dict | None) -> int | None:
    raw = (body or {}).get("restart_at")
    return parse_hms(raw) if raw else None


class LiveEngine:
    def __init__(self):
        self.db = DbWriter()
        self.store = TickStore()
        self.master: InstrumentMaster | None = None
        self.index_key: Key | None = None
        self.runners: dict[int, DeploymentRunner] = {}
        self.feeds: dict[str, XTSMarketFeed] = {}          # app_key -> feed
        self.brokers: dict[int, XTSBroker] = {}            # broker_account_id -> live adapter
        self._ws: dict[int, set[WebSocket]] = {}           # user_id -> sockets
        self._dirty: set[int] = set()
        self._tasks: list[asyncio.Task] = []
        self._feed_relogin_for: date | None = None
        self._waiting_broker: set[int] = set()            # restores blocked on a stale broker session (logged once)
        self.offline = False                               # outside connection hours: no broker socket, no keep-alive
        self._resume_errors: dict[str, str] = {}           # feed name -> last morning-connect error (logged once per text)
        self._lock = asyncio.Lock()
        self.started_at = time.time()


    async def start(self):
        self.offline = not _connection_hours()
        if self.offline:
            logger.info(f"[ENGINE] outside connection hours -- starting without broker sockets (they open at {self._next_connect()})")
        if config.LIVE_FEED_APP_KEY and config.LIVE_FEED_SECRET and config.LIVE_FEED_ROOT:
            try:
                await self._open_feed("platform", config.LIVE_FEED_ROOT, config.LIVE_FEED_APP_KEY, config.LIVE_FEED_SECRET)
            except Exception as e:
                logger.error(f"[ENGINE] platform feed failed to start: {e}")
        if secs_now() >= parse_hms(config.LIVE_SESSION_RESET_TIME):
            self._feed_relogin_for = today_ist()      # the start-up login is already after today's reset
        await self._restore_active()
        loop = asyncio.get_running_loop()
        self._tasks = [loop.create_task(self._broadcast_loop()), loop.create_task(self._scan_loop())]
        logger.info("[ENGINE] live engine started")


    async def stop(self):
        for t in self._tasks:
            t.cancel()
        for r in list(self.runners.values()):
            await r.stop()
        for b in self.brokers.values():
            await b.close()
        for f in self.feeds.values():
            await f.stop()
        self.db.flush()
        self.db.stop()


    async def _open_feed(self, name: str, root: str, app_key: str, secret: str) -> XTSMarketFeed:
        feed = self.feeds.get(app_key)
        if feed is not None:
            return feed
        from src.live.broker_store import _split_url
        origin, _ = _split_url(root, MARKETDATA_PATH)
        feed = XTSMarketFeed(origin, MARKETDATA_PATH, app_key, secret, self.store, config.LIVE_FEED_PUBLISH_FORMAT, name=name)
        await feed.start(connect=not self.offline)
        self.feeds[app_key] = feed
        if self.master is None or self.master.as_of != today_ist():
            self.master = await InstrumentMaster.load(feed.client, config.LIVE_MASTER_CACHE_DIR, today_ist(),
                                                      config.LIVE_SENSEX_INDEX_ID)
            self.index_key = (SEG_BSECM, self.master.index_instrument_id) if self.master.index_instrument_id else None
            if self.index_key:
                await feed.subscribe([self.index_key])
        return feed


    async def feed_for(self, broker_account_id: int | None) -> XTSMarketFeed:
        creds = BrokerAccountService.get_credentials(broker_account_id) if broker_account_id else None
        # a COLO account with its own market data keys reads prices from the COLO server itself
        colo = bool(creds and creds["broker"] == "arham_colo" and creds.get("marketdata_key"))
        if not colo and "platform" in [f.name for f in self.feeds.values()]:
            return next(f for f in self.feeds.values() if f.name == "platform")
        if broker_account_id is None:
            raise RuntimeError("No market data feed: set LIVE_FEED_* in .env or add market data keys to the broker account")
        if not creds or not creds.get("marketdata_key"):
            raise RuntimeError("Broker account has no market data API keys and no platform feed is configured")
        return await self._open_feed(f"acct{broker_account_id}", creds["origin"], creds["marketdata_key"], creds["marketdata_secret"])


    async def broker_for(self, dep: dict) -> Broker:
        settings = ExecutionSettings.from_dict(dep["settings"])
        if dep["mode"] != "live":
            return PaperBroker(self.store)
        acct = dep.get("broker_account_id")
        cached = self.brokers.get(acct)
        sess = BrokerAccountService.get_session(acct) if acct else None
        if not sess:
            raise RuntimeError("Broker session missing or expired -- log in again on the Broker Setup page")
        # reuse the adapter only while it holds TODAY's token: a fresh broker
        # login issues a new token and the old one stops working
        if cached is not None and not cached.session_lost and cached.client.token == sess["token"]:
            return cached
        if cached is not None:
            await cached.close()
        # ORDERS: an investor sends its login id, a Pro login the PRO placeholder, a dealer
        # trading a named client that client's code (dealer_client_id) -- derived here, so a
        # worker restart picks the rule up without a new broker login. BOOK: the session row
        # holds the mapped code (e.g. PRO200) since 2026-12-03; an older row holding the
        # placeholder gives no book id and the client falls back to the login id.
        xts_user = sess.get("xts_user_id") or sess.get("client_id")
        stored = sess.get("client_id")
        if sess.get("is_investor_client") is None:
            order_cid = stored                                   # pre-flag row: keep what was stored
        elif sess.get("dealer_client_id"):
            order_cid = sess["dealer_client_id"]
        else:
            order_cid = xts_user if sess["is_investor_client"] else PRO_CLIENT_PLACEHOLDER
        book_cid = stored if stored and stored != PRO_CLIENT_PLACEHOLDER else None
        broker = XTSBroker(sess["origin"], sess["interactive_path"], sess["token"], xts_user, order_cid,
                           book_client_id=book_cid)
        # StopLimit support as reported at login: False disables broker-side SL-L orders
        # for this account (stops stay in software); unknown -> try and fall back on rejection
        listed = (sess.get("order_types") or "").lower()
        broker.supports_stop_limit = ("stoplimit" in listed) if listed else None
        broker.on_session_lost = lambda acct=acct, token=sess["token"]: self._session_lost(acct, token)
        await broker.connect(sockets=not self.offline)
        self.brokers[acct] = broker
        # runners that started on an older session (overnight BTST / positional
        # holds) must exit through TODAY's token, not yesterday's
        for r in self.runners.values():
            if r.active and r.dep.get("broker_account_id") == acct and r.mode == "live":
                if getattr(r.broker, "session_lost", False):
                    r._event("Broker login received -- orders are enabled again"
                             + ("; click Resume to retry the failed leg(s)" if r.halted else ""))
                r.broker = broker
        return broker


    async def activate(self, deployment_id: int, restore: bool = False) -> dict:
        async with self._lock:
            runner = self.runners.get(deployment_id)
            if runner is not None and runner.active:
                return runner.snapshot()
            dep = store.get_deployment(deployment_id)
            if not dep:
                raise LookupError("Deployment not found")
            if dep["status"] in TERMINAL_STATUSES and not store.is_resumable(dep):
                raise ValueError(f"Deployment is {dep['status']}")
            if self._expired(dep):
                raise ValueError(f"Deployment's exit date {dep['exit_date']} has passed -- it was closed")
            try:
                feed = await self.feed_for(dep.get("broker_account_id"))
                broker = await self.broker_for(dep)
            except Exception as e:
                if restore:
                    # a held position must not be abandoned because the broker session is stale
                    # (yesterday's token): keep the status and let the 30 s scan retry after login
                    if deployment_id not in self._waiting_broker:
                        self._waiting_broker.add(deployment_id)
                        store.log_event(deployment_id, f"Waiting for broker login to resume: {e}", "warn")
                    raise
                store.update_deployment_status(deployment_id, "error", str(e)[:300])
                store.log_event(deployment_id, f"Cannot start: {e}", "error")
                raise
            self._waiting_broker.discard(deployment_id)
            runner = DeploymentRunner(self, dep, feed, broker, restore=restore)
            self.runners[deployment_id] = runner
            runner.start()
            self.notify(runner)
            return runner.snapshot()


    def _expired(self, dep: dict) -> bool:
        """A deployment whose exit date passed while no runner could run it (no broker login
        on its days) is closed in the database instead of being restored day after day."""
        if not dep.get("exit_date") or dep["exit_date"] >= today_ist():
            return False
        status = store.expire_deployment(dep["deployment_id"])
        logger.warning(f"[ENGINE] deployment {dep['deployment_id']} ({dep['status']}): exit date {dep['exit_date']} "
                       f"passed with no runner -- closed as {status}")
        return True


    async def command(self, deployment_id: int, cmd: str, body: dict | None = None) -> dict:
        if cmd == "activate":
            return await self.activate(deployment_id)
        runner = self.runners.get(deployment_id)
        if cmd == "archive":
            # an archived deployment leaves the live snapshot too (finished runners stay in memory until 16:00)
            if runner is not None and not runner.active:
                self.runners.pop(deployment_id, None)
                self._dirty.add(runner.user_id)
            return {"deployment_id": deployment_id}
        if runner is None:
            dep = store.get_deployment(deployment_id)
            if not dep:
                raise LookupError("Deployment not found")
            if dep["status"] in ("scheduled", "running", "paused") or store.is_resumable(dep):
                runner = self.runners.get((await self.activate(deployment_id, restore=True))["deployment_id"])
                try:
                    # the command must act on the restored legs, not on an empty runner
                    await asyncio.wait_for(runner._restored.wait(), RESTORE_WAIT_SECS)
                except asyncio.TimeoutError:
                    raise ValueError("Deployment is still being restored -- try again in a few seconds")
            else:
                raise ValueError(f"Deployment is {dep['status']}")
        if cmd == "pause":
            await runner.pause()
        elif cmd == "resume":
            await runner.resume(_restart_at(body))
        elif cmd == "squareoff":
            await runner.squareoff("manual")
        elif cmd == "manual":
            await runner.switch_to_manual("manual")
        elif cmd == "cancel":
            if runner.status not in ("scheduled", "paused"):
                raise ValueError("Cancel Deployment is only available while scheduled or paused -- use Square Off or Switch to Manual")
            await runner.cancel_deployment()
        else:
            raise ValueError("Unknown command")
        return runner.snapshot()


    async def squareoff_all(self, user_id: int) -> list[dict]:
        out = []
        for r in list(self.runners.values()):
            if r.user_id == user_id and r.active:
                await r.squareoff("manual_all")
                out.append(r.snapshot())
        return out

    async def restart_all(self, user_id: int, items: list[dict]) -> list[dict]:
        out = []
        for item in items:
            did = int(item.get("deployment_id") or 0)
            row = {"deployment_id": did, "status": None, "status_reason": None, "error": None}
            try:
                r = self.runners.get(did)
                if r is None or r.user_id != user_id:
                    raise LookupError("Deployment not found")
                await r.resume(_restart_at(item))
                row["status"], row["status_reason"] = r.status, r.status_reason
            except (LookupError, ValueError) as e:
                row["error"] = str(e)
            out.append(row)
        return out

    async def cancel_all(self, user_id: int) -> list[dict]:
        """Cancel Deployment for every scheduled / paused deployment of the user."""
        out = []
        for r in list(self.runners.values()):
            if r.user_id == user_id and r.status in ("scheduled", "paused"):
                row = {"deployment_id": r.id, "status": None, "error": None}
                try:
                    await r.cancel_deployment()
                    row["status"] = r.status
                except Exception as e:
                    row["error"] = str(e)
                out.append(row)
        return out

    async def manual_all(self, user_id: int) -> list[dict]:
        out = []
        for r in list(self.runners.values()):
            if r.user_id == user_id and r.active:
                await r.switch_to_manual("manual_all")
                out.append(r.snapshot())
        return out


    def snapshots(self, user_id: int) -> list[dict]:
        return [r.snapshot() for r in self.runners.values() if r.user_id == user_id]


    async def _restore_active(self):
        rows = store.list_active_deployments()
        for dep in rows:
            if self._expired(dep):
                continue
            try:
                await self.activate(dep["deployment_id"], restore=_needs_restore(dep))
                logger.info(f"[ENGINE] restored deployment {dep['deployment_id']} ({dep['status']})")
            except Exception as e:
                logger.error(f"[ENGINE] could not restore deployment {dep['deployment_id']}: {e}")


    def _session_lost(self, acct: int, token: str):
        """The broker rejected this account's token (daily reset / login elsewhere):
        clear the stored session so the Broker page shows logged-out and the user
        logs in again; `_refresh_brokers` rebuilds the adapter from that login."""
        sess = BrokerAccountService.get_session(acct)
        if sess and sess["token"] == token:
            self.db.submit(BrokerAccountService.invalidate_session, acct, "session rejected by the broker -- log in again")
            logger.warning(f"[ENGINE] broker account {acct}: session rejected by the broker -- waiting for a new login")
            for r in self.runners.values():
                if r.active and r.mode == "live" and r.dep.get("broker_account_id") == acct:
                    r._event("Broker session ended by the broker -- no order can be sent until you log in again "
                             "on the Broker Setup page", "error")

    async def _refresh_brokers(self):
        """A broker login on the API side issues a new token: rebuild that
        account's adapter (order socket) now, not at the next activation. Accounts whose
        adapter was dropped are covered too, as long as a live deployment still runs on them."""
        held = {r.dep.get("broker_account_id") for r in self.runners.values() if r.active and r.mode == "live"}
        for acct in set(self.brokers) | (held - {None}):
            b = self.brokers.get(acct)
            sess = BrokerAccountService.get_session(acct)
            if sess is None:
                if b is None:
                    continue
                # logged out (or expired): drop the adapter so no socket or order uses the dead token;
                # runners still holding it skip their periodic position check until the next login
                b.session_lost = True
                self.brokers.pop(acct, None)
                await b.close()
                logger.info(f"[ENGINE] broker account {acct}: session gone -- adapter dropped until the next login")
            elif b is None or sess["token"] != b.client.token or b.session_lost:
                try:
                    await self.broker_for({"mode": "live", "broker_account_id": acct, "settings": {}})
                    logger.info(f"[ENGINE] broker account {acct}: adapter rebuilt on the new login")
                except Exception as e:
                    logger.warning(f"[ENGINE] broker account {acct}: rebuild on the new login failed: {e}")

    async def _refresh_feeds(self):
        """Proactive market-data re-login right after the broker's daily session reset."""
        today = today_ist()
        if self._feed_relogin_for == today or secs_now() < parse_hms(config.LIVE_SESSION_RESET_TIME) + 60:
            return
        self._feed_relogin_for = today
        for f in self.feeds.values():
            if not f.suspended:
                await f.relogin("daily session reset")

    @staticmethod
    def _next_connect() -> str:
        today, reset = today_ist(), config.LIVE_SESSION_RESET_TIME
        day = today if is_trading_day(today) and secs_now() < parse_hms(reset) else next_trading_day(today)
        return f"{reset} on {day}"

    async def _connection_window(self):
        """Broker connections follow the market. At BROKER_DISCONNECT_SECS the market-data
        sockets, the order sockets and the keep-alive pings are closed; at the daily session
        reset time of the next trading day they are opened again. A planned close: runners,
        stored sessions and REST calls are untouched and no session-lost event is raised."""
        if not _connection_hours():
            if not self.offline:
                self.offline = True
                for x in list(self.feeds.values()) + list(self.brokers.values()):
                    try:
                        await x.suspend()
                    except Exception as e:
                        logger.warning(f"[ENGINE] closing a broker connection failed: {e}")
                logger.info(f"[ENGINE] market closed -- broker connections closed until {self._next_connect()}")
            return
        if self.offline:
            self.offline = False
            self._feed_relogin_for = today_ist()           # the connect below logs in after today's reset
            logger.info("[ENGINE] connection hours started -- opening broker connections")
            for b in list(self.brokers.values()):
                try:
                    await b.resume()
                except Exception as e:
                    logger.warning(f"[ENGINE] order socket reconnect failed: {e}")
        for f in list(self.feeds.values()):
            if not f.suspended:
                continue
            try:
                await f.resume()
                self._resume_errors.pop(f.name, None)
                logger.info(f"[ENGINE] market data feed {f.name} connected")
            except Exception as e:
                if self._resume_errors.get(f.name) != str(e):       # retried every scan, logged once per reason
                    self._resume_errors[f.name] = str(e)
                    logger.warning(f"[ENGINE] market data feed {f.name} not connected yet ({e}) -- retrying every 30s")

    async def _scan_loop(self):
        while True:
            try:
                await asyncio.sleep(30)
                await self._refresh_feeds()
                await self._refresh_brokers()
                await self._connection_window()
                for dep in store.list_active_deployments():
                    if dep["deployment_id"] not in self.runners and not self._expired(dep):
                        try:
                            await self.activate(dep["deployment_id"], restore=_needs_restore(dep))
                        except Exception as e:
                            if dep["deployment_id"] not in self._waiting_broker:
                                logger.error(f"[ENGINE] scan: deployment {dep['deployment_id']} failed to start: {e}")
                # forget finished runners after 16:00 so memory does not grow across days
                if secs_now() > 16 * 3600:
                    for did, r in list(self.runners.items()):
                        if not r.active and r.exit_date < today_ist() + timedelta(days=1):
                            self.runners.pop(did, None)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"[ENGINE] scan loop error: {e}")


    def notify(self, runner: DeploymentRunner):
        self._dirty.add(runner.user_id)


    def ws_register(self, user_id: int, ws: WebSocket):
        self._ws.setdefault(user_id, set()).add(ws)
        self._dirty.add(user_id)


    def ws_unregister(self, user_id: int, ws: WebSocket):
        socks = self._ws.get(user_id)
        if socks:
            socks.discard(ws)
            if not socks:
                self._ws.pop(user_id, None)


    def _payload(self, user_id: int) -> bytes:
        deps = self.snapshots(user_id)
        index_ltp = self.store.ltp(self.index_key) if self.index_key else None
        return orjson.dumps({
            "type": "snapshot", "ts": time.time(), "sensex": index_ltp,
            "total_mtm": round(sum(d["mtm"] for d in deps), 2),
            "deployments": deps,
        }, default=str)


    async def _broadcast_loop(self):
        while True:
            try:
                await asyncio.sleep(1.0)
                if not self._ws:
                    self._dirty.clear()
                    continue
                for user_id, socks in list(self._ws.items()):
                    # users with open positions get a tick every second; idle ones only on change
                    has_live = any(r.active for r in self.runners.values() if r.user_id == user_id)
                    if user_id not in self._dirty and not has_live:
                        continue
                    self._dirty.discard(user_id)
                    payload = self._payload(user_id)
                    for ws in list(socks):
                        try:
                            await ws.send_bytes(payload)
                        except Exception:
                            self.ws_unregister(user_id, ws)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"[ENGINE] broadcast error: {e}")


    def health(self) -> dict:
        return {
            "status": "ok",
            "uptime_sec": int(time.time() - self.started_at),
            "offline": self.offline,
            "master_loaded": self.master is not None,
            "master_as_of": str(self.master.as_of) if self.master else None,
            "index_key": self.index_key,
            "sensex_ltp": self.store.ltp(self.index_key) if self.index_key else None,
            "feeds": {k[-4:]: {"connected": f.connected, "remaining_subscriptions": f.remaining_subscriptions}
                      for k, f in self.feeds.items()},
            "brokers": {acct: {"stream": bool(b.stream and b.stream.connected), "session_lost": b.session_lost}
                        for acct, b in self.brokers.items()},
            "runners": {did: r.status for did, r in self.runners.items()},
            "ws_users": len(self._ws),
        }