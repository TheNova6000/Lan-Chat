"""
diagnostics.py — Rich error reporting and network diagnostics
=============================================================
Provides detailed, source-tagged error messages so you always know:
  • WHAT went wrong
  • WHERE it happened (which module/operation)
  • WHY it likely happened (probable cause)
  • HOW to fix it (actionable hint)

Also provides pre-flight network checks run at startup to catch
firewall/port issues before peers try to connect.
"""

import asyncio
import socket
import sys
import platform
import traceback
from enum import Enum

import display


# ── Error source tags (shown in every error line) ─────────────────────────────

class Src(str, Enum):
    DISCOVERY  = "DISCOVERY"
    TCP_IN     = "TCP-IN"
    TCP_OUT    = "TCP-OUT"
    HANDSHAKE  = "HANDSHAKE"
    PEER_LOOP  = "PEER-LOOP"
    BROADCAST  = "BROADCAST"
    FILE       = "FILE"
    NETWORK    = "NETWORK"
    STARTUP    = "STARTUP"


# ── Probable-cause map: exception type → human hint ──────────────────────────

_HINTS = {
    "ConnectionRefusedError": (
        "The remote port is closed or the peer's firewall is blocking it.\n"
        "  → Ask them to run:  netsh advfirewall firewall add rule name=\"LAN Chat\" "
        "dir=in action=allow protocol=TCP localport=9999\n"
        "  → Or temporarily disable Windows Defender Firewall to test."
    ),
    "TimeoutError": (
        "Connection timed out — the host may be offline, unreachable, or\n"
        "  behind a router that silently drops packets.\n"
        "  → Verify both machines are on the SAME WiFi network (not guest vs main).\n"
        "  → Try: ping <peer-ip> from the command line."
    ),
    "OSError": (
        "OS-level network error — possible causes:\n"
        "  → Port already in use: try a different port with  -p <port>\n"
        "  → No network interface available\n"
        "  → Permission denied (ports <1024 require admin on Windows)"
    ),
    "IncompleteReadError": (
        "Peer closed the connection mid-message — they likely disconnected\n"
        "  abruptly or sent a partial frame."
    ),
    "JSONDecodeError": (
        "Received data that isn't valid JSON — either a non-chat application\n"
        "  is on that port, or there's a protocol version mismatch."
    ),
}


def _hint(exc: Exception) -> str:
    """Return a tailored hint string for this exception type."""
    return _HINTS.get(type(exc).__name__, f"({type(exc).__name__}: {exc})")


# ── Public error printers ─────────────────────────────────────────────────────

def err(source: Src, message: str, exc: Exception = None, *, verbose: bool = False) -> None:
    """
    Print a richly-formatted error line.

    Format:
      [!] [SOURCE] message
              Cause: <hint>
              Detail: ExceptionType: str(exc)     ← only if verbose=True
    """
    lines = [f"[{source}] {message}"]

    if exc is not None:
        hint = _hint(exc)
        lines.append(f"         Cause : {hint}")
        if verbose:
            lines.append(f"         Detail: {type(exc).__name__}: {exc}")

    display.print_error("\n".join(lines))


def warn(source: Src, message: str) -> None:
    """Print a yellow warning (not an error, but worth knowing)."""
    display.print_system(f"[WARN/{source}] {message}")


def info(source: Src, message: str) -> None:
    """Print a cyan informational diagnostic line."""
    display.print_info(f"[{source}] {message}")


def exc_trace(source: Src, context: str, exc: Exception) -> None:
    """
    Print a full traceback for unexpected errors.
    Use this for bugs, not expected network failures.
    """
    display.print_error(
        f"[{source}] Unexpected error in {context}:\n"
        + traceback.format_exc()
    )


# ── Pre-flight checks ─────────────────────────────────────────────────────────

async def run_preflight(port: int) -> bool:
    """
    Run a set of diagnostic checks before entering the main loop.
    Returns True if all critical checks pass.

    Checks:
      1. Local IP detection
      2. TCP port availability (can we bind it?)
      3. UDP broadcast socket (can we open port 9998?)
      4. Outbound internet (can we reach 8.8.8.8:53 to verify routing?)
    """
    display.print_system("Running pre-flight network checks …")
    ok = True

    # ── 1. Local IP ───────────────────────────────────────────────────────────
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
        display.print_info(f"  [✓] Local IP detected      : {local_ip}")

        if local_ip.startswith("127."):
            warn(Src.STARTUP,
                 "Local IP is loopback — you may not be connected to WiFi.\n"
                 "         Auto-discovery and peer connections will only work locally.")
    except Exception as e:
        err(Src.STARTUP, "Could not detect local IP", e)
        ok = False

    # ── 2. TCP port bind ─────────────────────────────────────────────────────
    try:
        test_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        test_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        test_sock.bind(("0.0.0.0", port))
        test_sock.close()
        display.print_info(f"  [✓] TCP port {port} available")
    except OSError as e:
        err(Src.STARTUP,
            f"TCP port {port} is already in use or blocked",
            e)
        display.print_info(
            f"      → Try a different port:  python main.py -p {port + 1}"
        )
        ok = False

    # ── 3. UDP discovery port ─────────────────────────────────────────────────
    try:
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        udp.bind(("", 9998))
        udp.close()
        display.print_info("  [✓] UDP discovery port 9998 available")
    except OSError as e:
        warn(Src.STARTUP,
             f"UDP port 9998 may be in use — auto-discovery might not work ({e}).\n"
             "         You can still use /connect manually.")

    # ── 4. Basic routing check ────────────────────────────────────────────────
    try:
        loop = asyncio.get_event_loop()
        conn = await asyncio.wait_for(
            loop.create_connection(lambda: asyncio.BaseProtocol(), "8.8.8.8", 53),
            timeout=2.0,
        )
        conn[0].close()
        display.print_info("  [✓] Outbound routing working (reached 8.8.8.8:53)")
    except Exception:
        warn(Src.STARTUP,
             "Could not reach 8.8.8.8:53 — you may be offline or heavily firewalled.")

    # ── Platform hint ─────────────────────────────────────────────────────────
    if platform.system() == "Windows":
        display.print_info(
            f"\n  [i] Windows detected — if peers cannot connect, run this once as Admin:\n"
            f"      netsh advfirewall firewall add rule name=\"LAN Chat\" "
            f"dir=in action=allow protocol=TCP localport={port}"
        )

    display.print_system("Pre-flight done.\n")
    return ok


# ── Gateway IP guard ──────────────────────────────────────────────────────────

def is_likely_gateway(ip: str) -> bool:
    """
    Return True if this IP looks like a router/gateway rather than a peer.

    Common gateway patterns:
      x.x.x.1   — most home routers (192.168.x.1, 10.x.x.1, etc.)
      x.x.x.254 — some ISP/corporate gateways
      192.168.88.1 — MikroTik default
    """
    if not ip:
        return False
    parts = ip.split(".")
    if len(parts) != 4:
        return False
    last = parts[-1]
    return last in ("1", "254")