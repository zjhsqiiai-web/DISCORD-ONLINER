import asyncio
import json
import logging
import os
import random
import signal
import time
from typing import Optional

import aiohttp
from aiohttp import web

# --- Config ---
PORT = int(os.environ.get("PORT", 10000))
GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json"
STAGGER_SECONDS = 5
MAX_BACKOFF_SECONDS = 300
FATAL_CLOSE_CODES = {4004, 4010, 4011, 4013, 4014}

# Parse comma-separated tokens from BOT_TOKENS
RAW_TOKENS = [
    t.strip()
    for t in os.environ.get("BOT_TOKENS", "").split(",")
    if t.strip()
]
# Deduplicate while preserving order
TOKENS = list(dict.fromkeys(RAW_TOKENS))

if not TOKENS:
    raise SystemExit("[FATAL] No tokens found in BOT_TOKENS environment variable.")


class TokenRedactingFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        msg = super().format(record)
        for token in TOKENS:
            if len(token) > 8:
                msg = msg.replace(token, "[REDACTED_TOKEN]")
        return msg


handler = logging.StreamHandler()
handler.setFormatter(
    TokenRedactingFormatter("%(asctime)s [%(levelname)s] %(message)s")
)
log = logging.getLogger("keep-online")
log.setLevel(logging.INFO)
log.addHandler(handler)


class AccountSupervisor:
    def __init__(self, token: str, index: int, session: aiohttp.ClientSession):
        self.token = token
        self.id = f"Account#{index + 1}"
        self.session = session

        self.status = "INIT"  # INIT | CONNECTING | ONLINE | RECONNECTING | INVALID | STOPPED
        self.username: Optional[str] = None
        self.session_id: Optional[str] = None
        self.resume_url: Optional[str] = None
        self.last_seq: Optional[int] = None

        self.retry_count = 0
        self.ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    def start(self):
        self._task = asyncio.create_task(self._run_loop(), name=self.id)

    async def stop(self):
        self.status = "STOPPED"
        self._stop_event.set()
        if self.ws and not self.ws.closed:
            await self.ws.close(code=1000)
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run_loop(self):
        while not self._stop_event.is_set() and self.status != "INVALID":
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.error(f"[{self.id}] Connection error: {exc}")

            if self._stop_event.is_set() or self.status == "INVALID":
                break

            self.status = "RECONNECTING"
            self.retry_count += 1
            backoff = min(5 * (2 ** (self.retry_count - 1)), MAX_BACKOFF_SECONDS)
            delay = backoff + random.uniform(0.5, 3.0)
            log.warning(
                f"[{self.id}] Reconnecting in {delay:.1f}s (attempt {self.retry_count})"
            )
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    async def _connect_once(self):
        self.status = "CONNECTING"
        url = self.resume_url or GATEWAY_URL
        if "encoding=json" not in url:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}v=10&encoding=json"

        heartbeat_task: Optional[asyncio.Task] = None
        ack_received = True

        async with self.session.ws_connect(url, heartbeat=None, max_msg_size=0) as ws:
            self.ws = ws

            async def heartbeat_loop(interval_sec: float):
                nonlocal ack_received
                # Initial jitter per Discord Gateway spec
                await asyncio.sleep(interval_sec * random.uniform(0.1, 0.9))
                while not ws.closed and not self._stop_event.is_set():
                    if not ack_received:
                        log.warning(
                            f"[{self.id}] Missed heartbeat ACK (zombie socket). Reconnecting..."
                        )
                        await ws.close(code=4000)
                        return
                    ack_received = False
                    await ws.send_json({"op": 1, "d": self.last_seq})
                    await asyncio.sleep(interval_sec)

            try:
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        payload = json.loads(msg.data)
                        op = payload.get("op")
                        d = payload.get("d")
                        s = payload.get("s")
                        t = payload.get("t")

                        if s is not None:
                            self.last_seq = s

                        if op == 10:  # Hello
                            interval_sec = d["heartbeat_interval"] / 1000.0
                            ack_received = True
                            heartbeat_task = asyncio.create_task(
                                heartbeat_loop(interval_sec)
                            )

                            if self.session_id and self.last_seq is not None:
                                await ws.send_json(
                                    {
                                        "op": 6,  # Resume
                                        "d": {
                                            "token": self.token,
                                            "session_id": self.session_id,
                                            "seq": self.last_seq,
                                        },
                                    }
                                )
                            else:
                                await ws.send_json(
                                    {
                                        "op": 2,  # Identify
                                        "d": {
                                            "token": self.token,
                                            "properties": {
                                                "os": "linux",
                                                "browser": "Discord Client",
                                                "device": "desktop",
                                            },
                                            "presence": {
                                                "status": "online",
                                                "since": 0,
                                                "activities": [],
                                                "afk": False,
                                            },
                                        },
                                    }
                                )

                        elif op == 11:  # Heartbeat ACK
                            ack_received = True

                        elif op == 1:  # Immediate heartbeat requested
                            await ws.send_json({"op": 1, "d": self.last_seq})

                        elif op == 0:  # Dispatch
                            if t == "READY":
                                user = d.get("user", {})
                                self.username = user.get("username", "unknown")
                                self.session_id = d.get("session_id")
                                self.resume_url = d.get("resume_gateway_url")
                                self.status = "ONLINE"
                                self.retry_count = 0
                                log.info(f"[{self.id}] Online as {self.username}")
                            elif t == "RESUMED":
                                self.status = "ONLINE"
                                self.retry_count = 0
                                log.info(
                                    f"[{self.id}] Session resumed ({self.username or 'unknown'})"
                                )

                        elif op == 7:  # Reconnect requested by Discord
                            log.warning(f"[{self.id}] Gateway requested reconnect.")
                            await ws.close(code=4000)
                            break

                        elif op == 9:  # Invalid Session
                            resumable = bool(d)
                            log.warning(
                                f"[{self.id}] Invalid session (resumable={resumable})."
                            )
                            if not resumable:
                                self.session_id = None
                                self.resume_url = None
                                self.last_seq = None
                            await asyncio.sleep(random.uniform(2.0, 5.0))
                            await ws.close(code=4000)
                            break

                    elif msg.type in (
                        aiohttp.WSMsgType.CLOSE,
                        aiohttp.WSMsgType.CLOSED,
                        aiohttp.WSMsgType.ERROR,
                    ):
                        break
            finally:
                if heartbeat_task:
                    heartbeat_task.cancel()
                    try:
                        await heartbeat_task
                    except asyncio.CancelledError:
                        pass

                close_code = ws.close_code
                self.ws = None
                if close_code in FATAL_CLOSE_CODES:
                    self.status = "INVALID"
                    log.error(
                        f"[{self.id}] Fatal close code {close_code}. Halting retries for this token."
                    )
                elif not self._stop_event.is_set():
                    log.warning(f"[{self.id}] Disconnected (code={close_code})")

    def summary(self) -> dict:
        return {
            "id": self.id,
            "username": self.username,
            "status": self.status,
        }


async def main():
    start_time = time.time()
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        supervisors = [
            AccountSupervisor(token, idx, session)
            for idx, token in enumerate(TOKENS)
        ]

        # Lightweight HTTP server for Render + uptime pingers
        async def health_handler(_request: web.Request) -> web.Response:
            accounts = [s.summary() for s in supervisors]
            online_count = sum(1 for a in accounts if a["status"] == "ONLINE")
            return web.json_response(
                {
                    "ok": True,
                    "uptimeSeconds": int(time.time() - start_time),
                    "online": online_count,
                    "total": len(accounts),
                    "accounts": accounts,
                }
            )

        app = web.Application()
        app.router.add_get("/", health_handler)
        app.router.add_get("/health", health_handler)

        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", PORT)
        await site.start()
        log.info(f"Health server listening on port {PORT}")

        # Staggered startup so multiple accounts don't hammer the gateway at once
        log.info(f"Starting {len(supervisors)} account(s)...")
        for idx, sup in enumerate(supervisors):
            if stop_event.is_set():
                break
            sup.start()
            if idx < len(supervisors) - 1:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=STAGGER_SECONDS)
                except asyncio.TimeoutError:
                    pass

        await stop_event.wait()

        log.info("Shutting down gracefully...")
        await asyncio.gather(*(s.stop() for s in supervisors), return_exceptions=True)
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
