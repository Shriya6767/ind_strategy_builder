"""Thin async clients for the two Symphony XTS APIs.

Endpoints and payloads follow https://developers.symphonyfintech.in/doc/interactive/
and .../doc/apimarketdata/ (XTS "Binary Marketdata" API). A broker's XTS
install differs only in the origin and the two root paths (`/interactive` or
`/1interactive`, `/apimarketdata` or `/apimarketdata`), so both are
parameters here; HostLookUp returns the interactive one.

Design for speed:
* one persistent `httpx.AsyncClient` per session (keep-alive pool, no TLS
  handshake per order);
* orjson for every body;
* a slot throttle on the order endpoints (XTS: 10 order calls/s across
  place/modify/cancel, counted at the broker) so a burst of legs never draws a 429;
* the interactive Socket.IO stream pushes order/trade events, so fills are
  seen the moment the exchange confirms them -- no polling.
"""
from src.core.modules import (
    httpx, orjson, asyncio, time, json, Optional, Callable, Any,
)
from src.core.logger import get_logger
from src.core import constant
from src.core.constant import SEG_NAME, ORDER_OPEN_STATES, ORDER_TERMINAL_STATES, MARKETDATA_PATH
from src.live.sio_client import SocketIOClient

logger = get_logger(__name__)

# exchangeSegment numeric codes (market data API) and string codes (interactive).
SEG_BSECM, SEG_BSEFO, SEG_NSECM, SEG_NSEFO = 11, 12, 1, 2
SEG_CODE = {v: k for k, v in SEG_NAME.items()}

# xtsMessageCode
MSG_TOUCHLINE, MSG_DEPTH, MSG_CANDLE, MSG_OI = 1501, 1502, 1505, 1510


class XTSError(Exception):
    def __init__(self, description: str, code: str | None = None, http_status: int | None = None):
        super().__init__(description)
        self.description = description
        self.code = code
        self.http_status = http_status


class XTSTransportError(XTSError):
    """We could not talk to the XTS server -- the broker never answered.
    phase 'connect': nothing was sent (safe to retry);
    phase 'read'   : the request may have been received (verify before resending)."""
    def __init__(self, description: str, phase: str, kind: str):
        super().__init__(description)
        self.phase = phase
        self.kind = kind


_CONNECT_PHASE = (httpx.ConnectTimeout, httpx.ConnectError, httpx.PoolTimeout)


def _unwrap(body: Any) -> Any:
    """Both APIs answer {"type": "success", "result": ...}; the market data
    docs sometimes show the envelope inside a one-element list."""
    if isinstance(body, list) and body:
        body = body[0]
    if not isinstance(body, dict):
        raise XTSError(f"Unexpected XTS response: {str(body)[:200]}")
    if str(body.get("type", "")).lower() != "success":
        raise XTSError(body.get("description") or "XTS request failed", body.get("code"))
    return body.get("result")


class _OrderThrottle:
    """At most `rate` order calls in any rolling second AS THE BROKER RECEIVES THEM. A call
    takes one of `rate` slots before it is sent and the slot is free again `window` seconds
    after its REPLY arrived. The broker received that call before it replied, so the call
    that reuses the slot reaches the broker more than `window` later whatever the network
    delay of either one (counting from our send time once let an 11th call land inside the
    broker's second: HTTP 429). Calls beyond the limit wait; none is dropped."""

    def __init__(self, rate: int = 10, window: float = 1.0):
        self.rate, self.window = rate, window
        self._slots = asyncio.Semaphore(rate) if rate > 0 else None      # rate <= 0: throttle disabled
        self._hold_until = 0.0

    async def __aenter__(self):
        if self._slots is None:
            return
        await self._slots.acquire()
        try:
            wait = self._hold_until - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
        except BaseException:
            self._slots.release()
            raise

    async def __aexit__(self, *exc):
        if self._slots is not None:
            asyncio.get_running_loop().call_later(self.window, self._slots.release)

    def hold(self):
        """The broker answered 429: no order call is sent until a full window has passed."""
        self._hold_until = time.monotonic() + self.window


class _BaseClient:
    def __init__(self, origin: str, path: str, timeout: float = 10.0):
        self.origin = origin.rstrip("/")
        self.path = "/" + path.strip("/") if path else ""
        self.base_url = self.origin + self.path
        self.token: str | None = None
        self.user_id: str | None = None
        # Keep-alive pool: an idle connection is closed by US after KEEPALIVE_EXPIRY, before the
        # server's own idle timeout, so a request never goes out on a connection the server has
        # already dropped (only one connection is pinged: the read endpoints allow 1 request/second).
        self._http = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=httpx.Timeout(timeout, connect=3.0),
            headers={"Content-Type": "application/json"},
            limits=httpx.Limits(max_connections=16, max_keepalive_connections=8,
                                keepalive_expiry=constant.KEEPALIVE_EXPIRY),
        )

    def set_token(self, token: str, user_id: str | None = None):
        self.token = token
        self.user_id = user_id
        self._http.headers["authorization"] = token


    async def _request(self, method: str, path: str, *, json_body=None, params=None) -> Any:
        content = orjson.dumps(json_body) if json_body is not None else None
        try:
            r = await self._http.request(method, path, content=content, params=params)
        except (httpx.RemoteProtocolError, httpx.ReadError) as e:
            if method != "GET":
                raise XTSTransportError(f"{method} {path}: {e.__class__.__name__}: {e}", "read", e.__class__.__name__) from e
            # a pooled keep-alive connection the server had already closed: a read-only
            # call is idempotent, so repeat it once on a fresh connection
            try:
                r = await self._http.request(method, path, content=content, params=params)
            except httpx.HTTPError as e2:
                phase = "connect" if isinstance(e2, _CONNECT_PHASE) else "read"
                raise XTSTransportError(f"{method} {path}: {e2.__class__.__name__}: {e2}", phase, e2.__class__.__name__) from e2
        except httpx.HTTPError as e:
            phase = "connect" if isinstance(e, _CONNECT_PHASE) else "read"
            raise XTSTransportError(f"{method} {path}: {e.__class__.__name__}: {e}", phase, e.__class__.__name__) from e
        except RuntimeError as e:
            # httpx raises RuntimeError on a closed client: the session ended, nothing was sent
            raise XTSTransportError(constant.SESSION_LOST_ERROR, "connect", "SessionLost") from e
        try:
            body = orjson.loads(r.content) if r.content else {}
        except ValueError:
            raise XTSError(f"{method} {path}: HTTP {r.status_code} non-JSON response", http_status=r.status_code)
        if r.status_code >= 400 and not (isinstance(body, dict) and body.get("type") == "success"):
            desc = body.get("description") if isinstance(body, dict) else str(body)[:200]
            raise XTSError(desc or f"HTTP {r.status_code}", body.get("code") if isinstance(body, dict) else None, r.status_code)
        return _unwrap(body)


    async def aclose(self):
        await self._http.aclose()


# Interactive (orders) API
class XTSInteractiveClient(_BaseClient):
    ORDER_THROTTLE_RATE = constant.ORDER_THROTTLE_RATE
    ORDER_THROTTLE_WINDOW = constant.ORDER_THROTTLE_WINDOW
    RATE_LIMIT_RETRIES = constant.RATE_LIMIT_RETRIES
    MAX_IN_FLIGHT = constant.MAX_IN_FLIGHT
    CONNECT_RETRIES = constant.CONNECT_RETRIES
    RETRY_DELAY = constant.RETRY_DELAY
    WARM_CONNECTIONS = constant.WARM_CONNECTIONS
    KEEPALIVE_EVERY = constant.KEEPALIVE_EVERY
    GET_MIN_INTERVAL = constant.GET_MIN_INTERVAL

    def __init__(self, origin: str, path: str = "/interactive", timeout: float = 10.0):
        super().__init__(origin, path, timeout)
        self.client_id: str | None = None
        self.is_investor_client: bool | None = None
        self.client_codes: list[str] = []          # dealer/Pro logins: the client codes the broker maps to this login
        self.mapped_client_id: str | None = None   # the one code to READ the book with (override, else the single mapped code)
        self.book_client_id_override: str | None = None   # the worker sets it from the stored session (it never logs in)
        self.client_id_source: str = ""            # how the ORDER client id was chosen, for the login log and the Broker page
        self.enums: dict = {}
        self._throttle = _OrderThrottle(self.ORDER_THROTTLE_RATE, self.ORDER_THROTTLE_WINDOW)
        self._in_flight = asyncio.Semaphore(self.MAX_IN_FLIGHT)
        self._next_get: dict[str, float] = {}             # read endpoint -> earliest time of its next call
        self._get_queued: dict[tuple, asyncio.Task] = {}  # (endpoint, params) -> the call waiting for its turn

    async def _get(self, path: str, params=None) -> Any:
        """A read endpoint, at most one call per GET_MIN_INTERVAL (XTS rate-limit table:
        1 request/second each). Callers that arrive while a call is waiting for its turn
        share that call's reply, so ten legs polling the order book cost one request."""
        key = (path, tuple(sorted((params or {}).items())))
        task = self._get_queued.get(key)
        if task is None:
            task = asyncio.get_running_loop().create_task(self._get_in_turn(key, path, params))
            task.add_done_callback(lambda t: t.cancelled() or t.exception())
            self._get_queued[key] = task
        return await asyncio.shield(task)

    async def _get_in_turn(self, key: tuple, path: str, params) -> Any:
        now = time.monotonic()
        slot = max(now, self._next_get.get(path, 0.0))
        self._next_get[path] = slot + self.GET_MIN_INTERVAL
        try:
            if slot > now:
                await asyncio.sleep(slot - now)
        finally:
            self._get_queued.pop(key, None)
        return await self._request("GET", path, params=params)

    async def _order_call(self, method: str, path: str, *, json_body=None, params=None, tag: str = "") -> Any:
        """Order placement / modify / cancel with the rules a lost packet needs:
        connect-phase failures are retried (the broker saw nothing); a reply lost
        after sending (read phase) is resolved from the order book by the order's
        tag so an order is never duplicated. HTTP 429 (rate limit: the broker accepted
        nothing) holds every order call for one window and sends this one again."""
        async with self._in_flight:
            attempt, limited = 1, 0
            while True:
                try:
                    async with self._throttle:
                        return await self._request(method, path, json_body=json_body, params=params)
                except XTSTransportError as e:
                    if e.phase == "read":
                        if method == "POST" and tag:
                            found = await self._find_by_tag(tag)
                            if found is not None:
                                logger.warning(f"[XTS] {e.kind} on {path} but order {tag} is in the book -- adopted")
                                return found
                        raise
                    if attempt == self.CONNECT_RETRIES or e.kind == "SessionLost":
                        raise
                    logger.warning(f"[XTS] {e.kind} on {method} {path} (attempt {attempt}) -- retrying")
                    attempt += 1
                    await asyncio.sleep(self.RETRY_DELAY)
                except XTSError as e:
                    if e.http_status != 429 or limited == self.RATE_LIMIT_RETRIES:
                        raise
                    limited += 1
                    self._throttle.hold()
                    logger.warning(f"[XTS] HTTP 429 on {method} {path} {tag} (rate limit, {limited}/{self.RATE_LIMIT_RETRIES}) "
                                   f"-- order calls held for {self.ORDER_THROTTLE_WINDOW}s, then sent again")
                    if method == "POST" and tag:
                        found = await self._find_by_tag(tag)
                        if found is not None:
                            logger.warning(f"[XTS] HTTP 429 on {path} but order {tag} is in the book -- adopted")
                            return found

    async def _find_by_tag(self, tag: str) -> dict | None:
        try:
            for row in await self.order_book():
                if str(row.get("OrderUniqueIdentifier") or "") == tag:
                    return row
        except XTSError:
            pass
        return None

    async def warm_up(self) -> None:
        """Open the keep-alive connection at login (WARM_CONNECTIONS is 1: /user/profile
        allows one request per second)."""
        results = await asyncio.gather(*(self.profile() for _ in range(self.WARM_CONNECTIONS)), return_exceptions=True)
        bad = [r for r in results if isinstance(r, Exception)]
        if bad:
            logger.warning(f"[XTS] warm-up: {len(bad)}/{self.WARM_CONNECTIONS} connections failed ({bad[0]})")

    async def keepalive_loop(self) -> None:
        """One light request every KEEPALIVE_EVERY seconds keeps a connection open for the next
        order; the other pooled connections are closed by the client at KEEPALIVE_EXPIRY."""
        while True:
            await asyncio.sleep(self.KEEPALIVE_EVERY)
            results = await asyncio.gather(*(self.profile() for _ in range(self.WARM_CONNECTIONS)), return_exceptions=True)
            bad = [r for r in results if isinstance(r, Exception)]
            if bad:
                logger.debug(f"[XTS] keep-alive: {len(bad)}/{self.WARM_CONNECTIONS} pings failed ({bad[0]})")


    @staticmethod
    async def host_lookup(url: str, access_password: str, version: str = "interactive_1.0.1") -> tuple[str, str]:
        """POST <hostlookup url> -> (uniqueKey, connectionString). The
        connection string is the interactive base URL (origin + path)."""
        async with httpx.AsyncClient(timeout=10.0) as http:
            r = await http.post(url, content=orjson.dumps({"accesspassword": access_password, "version": version}),
                                headers={"Content-Type": "application/json"})
            body = orjson.loads(r.content)
        if isinstance(body, list) and body:
            body = body[0]
        # HostLookUp does not use the standard envelope on every install (this
        # broker answers type != "success" with description "Hostlookup
        # successful"), so judge it by its payload, not by `type`.
        result = (body.get("result") if isinstance(body, dict) else None) or {}
        unique_key = result.get("UniqueKey") or result.get("uniqueKey")
        conn_str = result.get("connectionString")
        if not unique_key and not conn_str:
            raise XTSError(f"HostLookUp failed: {(body or {}).get('description') or str(body)[:200]}",
                           (body or {}).get("code") if isinstance(body, dict) else None, r.status_code)
        logger.info(f"[XTS] hostlookup ok: connectionString={conn_str} uniqueKey={'yes' if unique_key else 'no'}")
        return unique_key, conn_str


    async def login(self, app_key: str, secret_key: str, unique_key: str | None = None,
                    dealer_client_id: str | None = None) -> dict:
        body = {"appKey": app_key, "secretKey": secret_key, "source": "WebAPI"}
        if unique_key:
            body["uniqueKey"] = unique_key
        result = await self._request("POST", "/user/session", json_body=body)
        self.set_token(result["token"], result.get("userID"))
        self.is_investor_client = bool(result.get("isInvestorClient", True))
        self.enums = result.get("enums") or {}
        # Symphony: isInvestorClient false = a dealer, and the reply then lists
        # the client codes mapped to it (clientCodes); clientID is mandatory for
        # a dealer and must be one of those codes (reference + official SDK).
        self.client_codes = [str(c).strip() for c in (result.get("clientCodes") or []) if str(c).strip()]
        # Two ids, verified live 2026-12-03. ORDERS: a Pro client's own orders are PRO
        # orders = the "*****" placeholder; its mapped code on an order is rejected
        # ("Client PRO200 is Pro Client, CLI Order is not allowed for Pro Client"), so
        # a code goes on orders only when dealer_client_id names a client to trade FOR.
        # BOOK (positions): the placeholder answers EMPTY, so reads use the mapped code.
        self.mapped_client_id = dealer_client_id or (self.client_codes[0] if len(self.client_codes) == 1 else None)
        if self.is_investor_client:
            self.client_id, self.client_id_source = self.user_id, "investor login id"
        elif dealer_client_id:
            self.client_id, self.client_id_source = dealer_client_id, "dealer_client_id override (CLI order for that client)"
        else:
            self.client_id, self.client_id_source = constant.PRO_CLIENT_PLACEHOLDER, "PRO order placeholder (own book)"
        logger.info(f"[XTS-INTERACTIVE] login user={self.user_id} investor={self.is_investor_client} "
                    f"orders clientID={self.client_id} ({self.client_id_source}); book clientID={self.book_client_id}; "
                    f"clientCodes={self.client_codes}")
        return result


    async def logout(self):
        try:
            await self._request("DELETE", "/user/session")
        finally:
            self.token = None


    def build_order(self, *, segment: str, instrument_id: int, side: str, quantity: int,
                    order_type: str = "LIMIT", product: str = "NRML", limit_price: float = 0.0,
                    stop_price: float = 0.0, tag: str = "", time_in_force: str = "DAY") -> dict:
        """The exact JSON the place-order endpoint takes. Built ahead of time
        for every leg so the entry hot path only patches the price."""
        payload = {
            "exchangeSegment": segment,
            "exchangeInstrumentID": int(instrument_id),
            "productType": product,
            "orderType": order_type,
            "orderSide": side,
            "timeInForce": time_in_force,
            "disclosedQuantity": 0,
            "orderQuantity": int(quantity),
            "limitPrice": float(limit_price),
            "stopPrice": float(stop_price),
            "orderUniqueIdentifier": tag[:20],
            "apiOrderSource": "StrategyBuilder",
        }
        if self.client_id:
            payload["clientID"] = self.client_id
        return payload


    async def place_order(self, payload: dict) -> str:
        """-> AppOrderID as a string. Acceptance only: the fill arrives on the
        order stream (or shows in the order book)."""
        result = await self._order_call("POST", "/orders", json_body=payload, tag=payload.get("orderUniqueIdentifier", ""))
        return str(result["AppOrderID"])


    async def modify_order(self, app_order_id: str, *, quantity: int, limit_price: float,
                           order_type: str = "LIMIT", product: str = "NRML", stop_price: float = 0.0,
                           tag: str = "", time_in_force: str = "DAY") -> str:
        body = {
            "appOrderID": str(app_order_id),                 # XTS V2: AppOrderID is a string (20-digit ids)
            "modifiedProductType": product,
            "modifiedOrderType": order_type,
            "modifiedOrderQuantity": int(quantity),
            "modifiedDisclosedQuantity": 0,
            "modifiedLimitPrice": float(limit_price),
            "modifiedStopPrice": float(stop_price),
            "modifiedTimeInForce": time_in_force,
            "orderUniqueIdentifier": tag[:20],
        }
        if self.client_id:
            body["clientID"] = self.client_id
        result = await self._order_call("PUT", "/orders", json_body=body)
        return str(result["AppOrderID"])


    async def cancel_order(self, app_order_id: str, tag: str = "") -> None:
        params = {"appOrderID": app_order_id}
        if tag:
            params["orderUniqueIdentifier"] = tag[:20]
        if self.client_id:
            params["clientID"] = self.client_id
        await self._order_call("DELETE", "/orders", params=params)


    async def cancel_all(self, segment: str = "BSEFO", instrument_id: int = 0) -> Any:
        body = {"exchangeSegment": segment, "exchangeInstrumentID": int(instrument_id)}
        if self.client_id:
            body["clientID"] = self.client_id
        async with self._throttle:
            return await self._request("POST", "/orders/cancelall", json_body=body)


    def _client_params(self) -> dict:
        return {"clientID": self.client_id} if self.client_id else {}


    @property
    def book_client_id(self) -> str | None:
        """The client code for portfolio READS. Orders may carry the PRO
        placeholder, but the position book answers that empty, so a read uses
        a real code: the chosen client id, else the single mapped code, else
        the login id. The worker rebuilds adapters from the stored session
        (token, user id, client id only), so this needs nothing persisted."""
        if self.book_client_id_override and self.book_client_id_override != constant.PRO_CLIENT_PLACEHOLDER:
            return self.book_client_id_override
        if self.mapped_client_id:
            return self.mapped_client_id
        if self.client_id and self.client_id != constant.PRO_CLIENT_PLACEHOLDER:
            return self.client_id
        return self.user_id


    def _book_params(self) -> dict:
        cid = self.book_client_id
        return {"clientID": cid} if cid else {}


    async def order_book(self) -> list[dict]:
        return await self._get("/orders", self._client_params()) or []


    async def order_history(self, app_order_id: str) -> list[dict]:
        params = {"appOrderID": app_order_id, **self._client_params()}
        return await self._get("/orders", params) or []


    async def trade_book(self) -> list[dict]:
        return await self._get("/orders/trades", self._client_params()) or []


    async def positions(self, day_or_net: str = "DayWise") -> list[dict]:
        params = {"dayOrNet": day_or_net, **self._book_params()}
        result = await self._get("/portfolio/positions", params)
        if isinstance(result, dict):
            return result.get("positionList") or []
        return result or []


    async def balance(self) -> dict:
        return await self._get("/user/balance", self._client_params()) or {}


    async def profile(self) -> dict:
        return await self._get("/user/profile", self._client_params()) or {}


    def stream(self) -> "XTSInteractiveStream":
        return XTSInteractiveStream(self.origin, self.path, self.token, self.user_id)


class XTSInteractiveStream:
    """Socket.IO feed of order / trade / position events for one session.
    Payloads arrive as JSON strings (sometimes dicts); handlers get dicts."""

    def __init__(self, origin: str, path: str, token: str, user_id: str):
        self.origin, self.path, self.token, self.user_id = origin, path, token, user_id
        self.sio: Optional[SocketIOClient] = None
        self.on_order: Optional[Callable[[dict], Any]] = None
        self.on_trade: Optional[Callable[[dict], Any]] = None
        self.on_position: Optional[Callable[[dict], Any]] = None
        self.on_logout: Optional[Callable[[], Any]] = None
        self.connected = False
        self.rejected = False


    @staticmethod
    def _parse(data) -> dict:
        if isinstance(data, (bytes, bytearray)):
            data = data.decode("utf-8", "replace")
        if isinstance(data, str):
            try:
                return orjson.loads(data)
            except ValueError:
                return {"raw": data}
        return data if isinstance(data, dict) else {"raw": data}


    def _bind(self, sio: SocketIOClient):
        def on_connect():
            self.connected = True
            logger.info(f"[XTS-INTERACTIVE] socket connected user={self.user_id}")

        def on_disconnect():
            self.connected = False
            logger.warning(f"[XTS-INTERACTIVE] socket disconnected user={self.user_id}")

        def forward(cb_attr):
            def handler(data=None):
                cb = getattr(self, cb_attr)
                if cb:
                    return cb(self._parse(data))
            return handler

        def logout(*_):
            logger.warning(f"[XTS-INTERACTIVE] server logged the session out user={self.user_id}")
            if self.on_logout:
                return self.on_logout()

        def kicked():
            # the server closed the namespace: the token is dead -- stop, do not loop
            if not self.rejected:
                self.rejected = True
                logger.error(f"[XTS-INTERACTIVE] session rejected by the server user={self.user_id} -- a fresh broker login is needed")
                sio._stopping = True
                if self.on_logout:
                    self.on_logout()

        sio.on_connect = on_connect
        sio.on_disconnect = on_disconnect
        sio.on_kick = kicked
        sio.on("joined", lambda data=None: logger.info(f"[XTS-INTERACTIVE] joined: {str(data)[:120]}"))
        sio.on("error", lambda data=None: logger.error(f"[XTS-INTERACTIVE] error: {str(data)[:300]}"))
        sio.on("order", forward("on_order"))
        sio.on("trade", forward("on_trade"))
        sio.on("position", forward("on_position"))
        sio.on("logout", logout)


    async def start(self):
        query = {"token": self.token, "userID": self.user_id, "apiType": "INTERACTIVE"}
        candidates = [(f"{self.path}/socket.io", 3), (f"{self.path}/socket.io", 4)]
        self.sio = SocketIOClient(self.origin, candidates, query, name=f"orders-{self.user_id}", log_frames=3)
        self._bind(self.sio)
        await self.sio.start()


    async def stop(self):
        if self.sio is not None:
            await self.sio.stop()


# Market data API
class XTSMarketDataClient(_BaseClient):
    def __init__(self, origin: str, path: str = MARKETDATA_PATH, timeout: float = 20.0):
        super().__init__(origin, path, timeout)


    async def login(self, app_key: str, secret_key: str) -> dict:
        body = {"appKey": app_key, "secretKey": secret_key, "source": "WebAPI"}
        result = await self._request("POST", "/auth/login", json_body=body)
        self.set_token(result["token"], result.get("userID"))
        return result


    async def logout(self):
        try:
            await self._request("DELETE", "/auth/logout")
        finally:
            self.token = None


    async def master(self, segments: list[str] = ("BSEFO",)) -> str:
        """Pipe-delimited contract master (one line per instrument)."""
        result = await self._request("POST", "/instruments/master", json_body={"exchangeSegmentList": list(segments)})
        return result if isinstance(result, str) else str(result)


    async def index_list(self, segment: int = SEG_BSECM) -> list[str]:
        result = await self._request("GET", "/instruments/indexlist", params={"exchangeSegment": segment})
        return (result or {}).get("indexList") or []


    @staticmethod
    def _parse_quotes(result) -> list[dict]:
        quotes = []
        for q in (result or {}).get("listQuotes") or []:
            if isinstance(q, str):
                try:
                    q = orjson.loads(q)
                except ValueError:
                    continue
            if isinstance(q, dict):
                quotes.append(q)
        return quotes


    async def quotes(self, instruments: list[dict], code: int = MSG_TOUCHLINE) -> list[dict]:
        body = {"instruments": instruments, "xtsMessageCode": code, "publishFormat": "JSON"}
        return self._parse_quotes(await self._request("POST", "/instruments/quotes", json_body=body))


    async def subscribe(self, instruments: list[dict], code: int = MSG_TOUCHLINE) -> tuple[list[dict], int | None]:
        """-> (snapshot quotes, remaining subscription count). The ack carries
        the current quote of each instrument, so a subscribe doubles as a
        batch quote request -- used for strike selection at entry time."""
        body = {"instruments": instruments, "xtsMessageCode": code}
        result = await self._request("POST", "/instruments/subscription", json_body=body)
        return self._parse_quotes(result), (result or {}).get("Remaining_Subscription_Count")


    async def unsubscribe(self, instruments: list[dict], code: int = MSG_TOUCHLINE) -> None:
        body = {"instruments": instruments, "xtsMessageCode": code}
        await self._request("PUT", "/instruments/subscription", json_body=body)


    async def ohlc(self, segment: int, instrument_id: int, start: str, end: str, compression: str = "60") -> list[dict]:
        params = {"exchangeSegment": segment, "exchangeInstrumentID": instrument_id,
                  "startTime": start, "endTime": end, "compressionValue": compression}
        result = await self._request("GET", "/instruments/ohlc", params=params)
        return (result or {}).get("dataReponse") or (result or {}).get("dataResponse") or result or []


async def _maybe_await(value):
    if asyncio.iscoroutine(value):
        await value