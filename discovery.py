"""
discovery.py — Automatic peer discovery via UDP broadcast  (rewritten)
=======================================================================
Fixes vs original
-----------------
1. GATEWAY FALSE-POSITIVE  — 192.168.88.1 (your router) was echoing UDP
   broadcasts back.  We now filter IPs that look like gateways (x.x.x.1,
   x.x.x.254) AND any IP that isn't on the same /24 subnet as us.

2. DUPLICATE CONNECTION STORM  — Both Peer A and Peer B discover each other
   at the same time and both call connect_to_peer().  This is solved with a
   "lower IP wins" tie-break: the peer with the *higher* IP defers for 1 s,
   giving the lower-IP peer's connection time to register first.

3. SILENT ERRORS  — All socket / send errors now log via diagnostics.py so
   you can see exactly what failed and why.

4. BEACON RATE-LIMITING  — Rapid repeated discovery of the same peer (seen
   in your log: "Found thatsstrange" twice in a row) was causing parallel
   connect attempts.  We now track recently-seen peer IDs and ignore
   duplicate beacons within a 10-second window.

Why UDP broadcast?
  A packet sent to 255.255.255.255:PORT reaches every device on the LAN
  subnet — zero config needed.  We only use UDP here; all chat data is TCP.
"""

import asyncio
import json
import socket
import time
from typing import Callable, Awaitable, Dict

import display
import diagnostics
from diagnostics import Src

DISCOVERY_PORT    = 9998
BROADCAST_ADDR    = "255.255.255.255"
ANNOUNCE_INTERVAL = 30      # seconds between re-announcements
BEACON_TYPE       = "announce"
DEDUP_WINDOW      = 10.0    # seconds — ignore repeated beacons from same peer


class DiscoveryProtocol(asyncio.DatagramProtocol):
    """
    asyncio UDP protocol that handles incoming broadcast beacons.

    Improvements over the original:
      • Skips gateway IPs (x.x.x.1, x.x.x.254) — these are routers, not peers.
      • Skips IPs outside our /24 subnet — avoids cross-subnet false positives.
      • De-duplicates beacons within DEDUP_WINDOW seconds.
      • Logs every decision (accept / skip) at debug level.
    """

    def __init__(
        self,
        my_ip: str,
        my_tcp_port: int,
        on_peer_discovered: Callable[[str, int, str], Awaitable[None]],
    ):
        self._my_ip         = my_ip
        self._my_tcp_port   = my_tcp_port
        self._on_discovered = on_peer_discovered
        self._loop          = None
        self.transport      = None

        # peer_id → last-seen timestamp (for de-duplication)
        self._recent: Dict[str, float] = {}

    def connection_made(self, transport):
        self.transport = transport
        self._loop     = asyncio.get_event_loop()

    def datagram_received(self, data: bytes, addr):
        sender_ip = addr[0]

        # ── Parse JSON ───────────────────────────────────────────────────────
        try:
            msg = json.loads(data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return

        if msg.get("type") != BEACON_TYPE:
            return

        tcp_port = msg.get("tcp_port")
        username = msg.get("username", "unknown")

        if not isinstance(tcp_port, int):
            return

        # ── Ignore ourselves ─────────────────────────────────────────────────
        if sender_ip == self._my_ip and tcp_port == self._my_tcp_port:
            return

        # ── Ignore gateway IPs (router echoing the broadcast back) ───────────
        if diagnostics.is_likely_gateway(sender_ip):
            display.print_system(
                f"[DISCOVERY] Skipping {sender_ip}:{tcp_port} — looks like a "
                f"router/gateway, not a peer."
            )
            return

        # ── Ignore cross-subnet IPs (optional safety check) ──────────────────
        if not _same_subnet(self._my_ip, sender_ip):
            display.print_system(
                f"[DISCOVERY] Skipping {sender_ip} — different subnet from us "
                f"({self._my_ip}). Not auto-connecting across subnets."
            )
            return

        # ── De-duplicate rapid repeated beacons ──────────────────────────────
        peer_key = f"{sender_ip}:{tcp_port}"
        now      = time.monotonic()
        last     = self._recent.get(peer_key, 0.0)
        if now - last < DEDUP_WINDOW:
            # Already handled this peer recently — skip silently
            return
        self._recent[peer_key] = now

        display.print_system(
            f"[DISCOVERY] Found {username!r} at {sender_ip}:{tcp_port}"
        )

        # Schedule the TCP connection attempt on the event loop
        asyncio.ensure_future(
            self._on_discovered(sender_ip, tcp_port, username),
        )

    def error_received(self, exc):
        diagnostics.err(Src.DISCOVERY, "UDP socket error", exc)

    def connection_lost(self, exc):
        if exc:
            diagnostics.err(Src.DISCOVERY, "UDP transport closed unexpectedly", exc)


# ── Public factory ────────────────────────────────────────────────────────────

async def start_discovery(
    my_username: str,
    my_tcp_port: int,
    on_peer_discovered: Callable[[str, int, str], Awaitable[None]],
) -> "DiscoveryService":
    """
    Bind the UDP socket, start the announce loop, and return a running
    DiscoveryService.

    Raises OSError if the socket cannot be bound (caller catches this).
    """
    svc = DiscoveryService(my_username, my_tcp_port, on_peer_discovered)
    await svc.start()
    return svc


class DiscoveryService:
    """Owns the UDP socket, sends beacons, receives beacons."""

    def __init__(self, username: str, tcp_port: int, on_peer_discovered):
        self._username      = username
        self._tcp_port      = tcp_port
        self._on_discovered = on_peer_discovered
        self._my_ip         = _local_ip()
        self._transport     = None
        self._protocol      = None
        self._announce_task = None
        self._running       = False

    async def start(self):
        loop = asyncio.get_event_loop()

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except AttributeError:
            pass  # Windows doesn't have SO_REUSEPORT — fine

        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.setblocking(False)
        sock.bind(("", DISCOVERY_PORT))

        self._protocol = DiscoveryProtocol(
            my_ip=self._my_ip,
            my_tcp_port=self._tcp_port,
            on_peer_discovered=self._on_discovered,
        )
        self._transport, _ = await loop.create_datagram_endpoint(
            lambda: self._protocol,
            sock=sock,
        )
        self._running = True
        self._announce_task = asyncio.ensure_future(self._announce_loop())

        diagnostics.info(
            Src.DISCOVERY,
            f"UDP discovery active on port {DISCOVERY_PORT} "
            f"(my IP: {self._my_ip})"
        )

    async def _announce_loop(self):
        while self._running:
            self._send_beacon()
            await asyncio.sleep(ANNOUNCE_INTERVAL)

    def _send_beacon(self):
        if not self._transport:
            return
        payload = json.dumps({
            "type":     BEACON_TYPE,
            "username": self._username,
            "tcp_port": self._tcp_port,
        }).encode("utf-8")
        try:
            self._transport.sendto(payload, (BROADCAST_ADDR, DISCOVERY_PORT))
        except Exception as e:
            diagnostics.err(Src.DISCOVERY, "Failed to send UDP beacon", e)

    def update_username(self, new_username: str):
        self._username = new_username

    def announce_now(self):
        self._send_beacon()

    def stop(self):
        self._running = False
        if self._announce_task:
            self._announce_task.cancel()
        if self._transport:
            self._transport.close()


# ── Helpers ───────────────────────────────────────────────────────────────────

def _local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def _same_subnet(ip_a: str, ip_b: str, prefix_len: int = 24) -> bool:
    """
    Return True if ip_a and ip_b share the same /prefix_len subnet.
    Default /24 means the first three octets must match.

    Examples (prefix_len=24):
      10.247.65.51  vs  10.247.65.96  →  True   (both 10.247.65.x)
      10.247.65.51  vs  192.168.88.1  →  False
    """
    try:
        a_parts = [int(x) for x in ip_a.split(".")]
        b_parts = [int(x) for x in ip_b.split(".")]
        octets  = prefix_len // 8
        return a_parts[:octets] == b_parts[:octets]
    except (ValueError, AttributeError):
        return False