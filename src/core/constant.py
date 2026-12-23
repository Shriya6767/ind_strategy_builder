REENTRY_MODES = ("RE_ASAP", "RE_ASAP_REVERSE", "RE_COST", "RE_COST_REVERSE", "RE_MOMENTUM", "RE_MOMENTUM_REVERSE", "LAZY_LEG")

OVERALL_REENTRY_MODES = ("RE_ASAP", "RE_ASAP_REVERSE", "RE_MOMENTUM", "RE_MOMENTUM_REVERSE")

# Sensex option lot size (BSE, since Nov 2024). PnL = price move * QUANTITY * lot_size.
QUANTITY = 20

COST_BUFFER_PCT = 0.05

PREMIUM_MATCH_TOLERANCE = 0.30

MARKET_OPEN_SECS = 9 * 3600 + 15 * 60        # 09:15:00
MARKET_CLOSE_SECS = 15 * 3600 + 40 * 60      # 15:40:00 -- BSE F&O close since MARKET_CLOSE_EXTENDED_FROM (the live worker's close)
MARKET_CLOSE_SECS_BEFORE = 15 * 3600 + 30 * 60   # 15:30:00 -- close of every session before MARKET_CLOSE_EXTENDED_FROM
MARKET_CLOSE_EXTENDED_FROM = "2026-08-03"    # first session traded to 15:40 (backtest day-1 close switches here)
OVERNIGHT_PAUSE_SECS = 15 * 3600 + 45 * 60   # BTST / positional holds pause at 15:45
BROKER_DISCONNECT_SECS = 16 * 3600           # 16:00 -- broker sockets + keep-alive closed until LIVE_SESSION_RESET_TIME of the next trading day
ENTRY_TIME_WINDOW = ("09:15:15", "15:39:00")   # AlgoTest's activation dialog limits (close - 1 min)
EXIT_TIME_WINDOW = ("09:15:05", "15:39:30")
DEFAULT_ENTRY_TIME = "09:16:00"
DEFAULT_EXIT_TIME = "15:30:00"

SUPPORTED_STRATEGY_TYPES = ("intraday", "sequential", "btst", "positional")
MULTIDAY_TYPES = ("btst", "positional")
MOMENTUM_TYPES = ("POINTS_UP", "POINTS_DOWN", "PERCENT_UP", "PERCENT_DOWN",
                  "UNDERLYING_POINTS_UP", "UNDERLYING_POINTS_DOWN", "UNDERLYING_PERCENT_UP", "UNDERLYING_PERCENT_DOWN")
PREMIUM_TYPES = ("POINTS", "PERCENT")
UNDERLYING_TYPES = ("UNDERLYING_POINTS", "UNDERLYING_PERCENT")
SENSEX_UNDERLYING = "SENSEX"
STRIKE_STEP = 100                            # BSE lists Sensex strikes every 100 points

ACTIVE_STATUSES = ("scheduled", "running", "paused")
TERMINAL_STATUSES = ("squared_off", "completed", "error", "cancelled", "manual")
OPEN_STATUSES = ("open", "exiting")
PENDING_STATUSES = ("pending", "entering", "waiting")
# status_reason suffix of a RECOVERABLE error (AlgoTest's Error state): the worker keeps the
# runner, the open legs stay monitored and Resume retries the failed leg(s)
RESUME_HINT = "-- click Resume to retry"
RESUME_RETRY_SECS = 60          # Resume: the failed legs are retried for this long, then Resume is offered again
RESUME_RETRY_GAP_SECS = 5       # pause between two placements of the same leg inside the Resume window
OVERNIGHT_REASON = "market closed -- restart before 09:15"
RESTART_REASON = "restart scheduled at "
MARGIN_ERROR_MARKERS = ("margin", "insufficient", "fund")     # broker rejection texts that mean a margin shortfall

REENTRY_CUTOFF_SECS = 60        # no fresh entry (re-entry / conditional fill) inside this window before exit_time
STALE_LTP_SECS = 30             # log (never an event) when a leg's LTP is older than this
STALE_WARN_EVERY_SECS = 30      # at most one such log line per leg per this interval
QUOTE_CHECK_GAP_SECS = 1.0      # log-only broker quote checks (stale LTP) go out one at a time, this far apart
QUOTE_CHECK_EVERY_SECS = 300    # a stale open leg under monitoring: one such check per contract per this interval, all strategies together
RECONCILE_EVERY_SECS = 60       # live mode: compare open legs with the broker's position book this often
RECONCILE_GRACE_SECS = 20       # a leg filled less than this long ago is not judged against the position book
PREDECESSOR_POLL_SECS = 5       # how often a successor deployment checks whether the older one has exited
RESTORE_WAIT_SECS = 6           # a command on a deployment being restored waits this long for its legs to load
CHASE_STEP_SECS = 2             # how often an unfilled limit is re-priced while chasing
WAIT_SAVE_EVERY_SECS = 5        # range high/low progress is written at most this often per leg
SL_REFRESH_EVERY_SECS = 30      # safety-net poll of a resting SL-L order when the order socket is quiet
EXIT_RETRY_BASE_SECS = 5        # first automatic retry after a rejected / unfilled exit; doubles each time ...
EXIT_RETRY_MAX_SECS = 60        # ... up to this cap
EXIT_RETRY_TRANSIENT_SECS = 5   # fixed cadence while the broker rejects for a connectivity fault (see below)
TRANSIENT_BROKER_MARKERS = ("not connected", "adapter", "could not reach", "no reply", "broker session ended")

TICK = 0.05
VALID_DAYS = ("M", "T", "W", "Th", "F", "Sa", "Su")
MPP_SLABS = ((10, 5.0), (100, 3.0), (500, 2.0), (float("inf"), 1.0))   # option premium upper bound -> protection %

# The binary market data API is the only one we use (both XTS servers): REST replies are
# JSON, the socket streams `xts-binary-packet` frames whatever publishFormat is requested.
MARKETDATA_PATH = "/apibinarymarketdata"
SEG_NAME = {11: "BSECM", 12: "BSEFO", 1: "NSECM", 2: "NSEFO", 3: "NSECD", 13: "BSECD"}
ORDER_OPEN_STATES = ("New", "Open", "PendingNew", "Replaced", "PartiallyFilled", "PendingReplace", "PendingCancel")
ORDER_TERMINAL_STATES = ("Filled", "Cancelled", "Rejected")
# XTS Interactive rate-limit table (developers.symphonyfintech.in/doc/interactive): place + modify +
# cancel share 10 requests/second; the read endpoints (profile, balance, order book, trade book,
# positions, holdings) allow 1 request/second EACH. Exceeding a limit returns HTTP 429.
ORDER_THROTTLE_RATE = 9         # order calls per window: one under the documented 10 (the broker's count may be off by one)
ORDER_THROTTLE_WINDOW = 1.1     # an order slot is free again this long after its REPLY arrived (the broker's rolling second + margin)
RATE_LIMIT_RETRIES = 3          # an order call answered HTTP 429 (nothing accepted) is sent again this many times
GET_MIN_INTERVAL = 1.0         # seconds between two calls of the same read endpoint
MAX_IN_FLIGHT = 8               # order calls in flight at once (a 50-leg strategy streams, it does not burst)
CONNECT_RETRIES = 3             # attempts when the TCP connect fails (nothing was sent yet)
RETRY_DELAY = 0.2
WARM_CONNECTIONS = 1            # one keep-alive ping at a time: /user/profile allows 1 request/second
KEEPALIVE_EVERY = 20.0          # seconds between keep-alive pings (servers drop idle connections after ~60 s)
KEEPALIVE_EXPIRY = 30.0         # the client closes a connection idle this long itself, before the server does
SESSION_LOST_ERROR = "broker session ended -- log in again on the Broker Setup page"
ENTRY_UNRESOLVED_ERROR = "entry unresolved across restart"     # a leg found 'entering' with no filled order at restore
LOGIN_DEDUPE_SECS = 10          # a second login call inside this window reuses the session (one session per app key)
NOT_RESTARTED_REASON = "not restarted before exit time -- position still open at the broker"
POLL_AFTER_SECONDS = 3.0        # order socket silent this long -> poll the order book
PRO_CLIENT_PLACEHOLDER = "*****"   # XTS gateway shorthand for a dealer's own PRO book; undocumented, and the position book answers it EMPTY
SESSION_DEAD_MARKERS = ("session has been expired", "session expired", "invalid token", "token/authorization",
                        "wrong instance", "not logged in")
FEED_RELOGIN_EVERY_SECS = 60    # a kicked market-data session logs in again at most this often
BINARY_STATS_EVERY_SECS = 60    # log-only: one line per feed per this interval on the packets received and the prices stored
BINARY_DUMPS = 3                # log-only: raw bytes of the first this-many messages per feed that could not be read to their end
HOST_LOOKUP_DEFAULT_PASSWORD = "2021HostLookUpAccess"   # Symphony's documented default
SIO_RECONNECT_MIN, SIO_RECONNECT_MAX = 1.0, 15.0
SIO_KICK_MIN, SIO_KICK_MAX = 30.0, 300.0        # the server keeps closing the namespace (dead token)
SIO_OPEN_TIMEOUT = 15.0

OTP_TTL_MINUTES = 5             # a code is valid for this long
OTP_RESEND_SECONDS = 30         # minimum gap between two codes to one address
OTP_MAX_ATTEMPTS = 5            # wrong guesses before the code is burnt
PASSWORD_MIN_LENGTH = 8
JWT_ALGORITHM = "HS256"
