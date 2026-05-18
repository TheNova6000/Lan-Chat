"""
display.py — Thread-safe terminal output with ANSI formatting
=============================================================
The key challenge in a terminal chat app is making incoming messages appear
without clobbering what the user is currently typing.

Strategy used here:
  1. Every print goes through _interrupt_print() which:
       a. Moves to the start of the current line and clears it  (\r\033[K)
       b. Writes the message line
       c. Reprints the input prompt on a fresh line
  2. A threading.Lock serialises all writes so concurrent coroutines
     don't interleave characters.

The user's readline buffer is managed by the terminal/OS and is NOT
disturbed by this approach — the cursor simply returns to the prompt
after each message is displayed.
"""

import sys
import threading
import datetime

from identity import colorize, ANSI_RESET, ANSI_BOLD, ANSI_DIM

# ── Internal state ────────────────────────────────────────────────────────────
_lock          = threading.Lock()
_current_prompt = "> "   # Updated by set_prompt() when the username is known


# ── Configuration ─────────────────────────────────────────────────────────────

def set_prompt(prompt: str) -> None:
    """
    Store the prompt string so we can redraw it after each incoming message.
    Call this once the username is set, and again after /setname.
    """
    global _current_prompt
    _current_prompt = prompt


# ── Core output primitive ─────────────────────────────────────────────────────

def _interrupt_print(line: str) -> None:
    """
    Clear the terminal input line, print one message, then redraw the prompt.

    \r        — move cursor to column 0 of current line
    \033[K    — erase from cursor to end of line (clears typed input visually)
    """
    with _lock:
        sys.stdout.write(f"\r\033[K{line}\n{_current_prompt}")
        sys.stdout.flush()


# ── Typed message printers ────────────────────────────────────────────────────

def print_chat(username: str, message: str, ts: str = "") -> None:
    """
    Display a chat message:  [HH:MM:SS] Username: message
    """
    ts_part = f"{ANSI_DIM}[{ts}]{ANSI_RESET} " if ts else ""
    _interrupt_print(f"{ts_part}{colorize(username)}: {message}")


def print_system(message: str) -> None:
    """
    Display a system/status line:  *** HH:MM:SS  message ***
    Used for join/leave events and connection status.
    """
    now = datetime.datetime.now().strftime("%H:%M:%S")
    _interrupt_print(f"{ANSI_DIM}[{now}] *** {message} ***{ANSI_RESET}")


def print_info(message: str) -> None:
    """
    Display an informational line (command output, help text, etc.)
    Rendered in cyan so it's visually distinct from chat.
    """
    _interrupt_print(f"\033[96m{message}{ANSI_RESET}")


def print_error(message: str) -> None:
    """
    Display an error line in red.
    """
    _interrupt_print(f"\033[91m[!] {message}{ANSI_RESET}")


def print_file_progress(message: str) -> None:
    """
    Display a file-transfer status update in yellow.
    """
    _interrupt_print(f"\033[93m[FILE] {message}{ANSI_RESET}")


# ── Banner ────────────────────────────────────────────────────────────────────

def print_banner() -> None:
    """Print the startup banner (called once before the event loop starts)."""
    banner = (
        "\n\033[96m"
        "╔══════════════════════════════════════════════════════╗\n"
        "║           LAN Group Chat  —  P2P over WiFi           ║\n"
        "║                                                      ║\n"
        "║  Commands:  /connect  /peers  /myip  /sendfile       ║\n"
        "║             /name  /setname  /help  /exit            ║\n"
        "╚══════════════════════════════════════════════════════╝"
        "\033[0m\n"
    )
    print(banner)


def print_help() -> None:
    """Print the command reference."""
    help_text = (
        "\n\033[96m  ── Commands ───────────────────────────────────────────\033[0m\n"
        "  /connect [ip] [port]   Connect to a peer on the LAN\n"
        "                         (omit args to be prompted interactively)\n"
        "  /peers                 List all currently connected peers\n"
        "  /myip                  Show your local IP address and port\n"
        "  /sendfile [path]       Send a file to all connected peers\n"
        "  /name                  Show your current username\n"
        "  /setname <newname>     Change your username\n"
        "  /help                  Show this help\n"
        "  /exit                  Leave the chat gracefully\n"
        "\n"
        "  Just type text and press Enter to send a message to all peers.\n"
        "  Files are saved in the  downloads/  folder.\n"
    )
    print_info(help_text)
