"""
identity.py — Username management and terminal color assignment
===============================================================
Each peer in the chat has a username that:
  • Is chosen at startup (prompted interactively or via --username flag)
  • Is sent in every handshake so all nodes know who is who
  • Gets a deterministic ANSI color derived from its hash, so the same
    username always appears in the same color on every device
"""

# ── ANSI escape constants ─────────────────────────────────────────────────────
ANSI_RESET  = "\033[0m"
ANSI_BOLD   = "\033[1m"
ANSI_DIM    = "\033[2m"

# Color palette — bright enough to read on both light and dark terminals.
# Index is chosen deterministically via hash(username) % len(PALETTE).
_PALETTE = [
    "\033[91m",  # bright red
    "\033[92m",  # bright green
    "\033[93m",  # bright yellow
    "\033[94m",  # bright blue
    "\033[95m",  # bright magenta
    "\033[96m",  # bright cyan
    "\033[33m",  # yellow
    "\033[36m",  # cyan
    "\033[35m",  # magenta
    "\033[32m",  # green
]


# ── Public helpers ────────────────────────────────────────────────────────────

def username_color(username: str) -> str:
    """Return the ANSI color escape code assigned to this username."""
    return _PALETTE[hash(username) % len(_PALETTE)]


def colorize(username: str) -> str:
    """
    Wrap a username in bold + its assigned color.
    Example output: bold magenta "Alice"
    """
    return f"{ANSI_BOLD}{username_color(username)}{username}{ANSI_RESET}"


def sanitize_username(name: str) -> str:
    """
    Strip leading/trailing whitespace, collapse internal spaces, and
    truncate to 20 characters.  Returns "" if the result is empty.
    """
    name = " ".join(name.split())   # normalise whitespace
    return name[:20]


def make_unique(desired: str, existing: set) -> str:
    """
    If `desired` is already in `existing`, append _2, _3, … until
    a free name is found.

    Example:
        make_unique("Alice", {"Alice", "Alice_2"})  →  "Alice_3"
    """
    if desired not in existing:
        return desired
    i = 2
    while f"{desired}_{i}" in existing:
        i += 1
    return f"{desired}_{i}"


def prompt_username() -> str:
    """
    Interactive username prompt.  Loops until a non-empty name is entered.
    Called once at startup before the asyncio loop begins.
    """
    print("\n\033[96m  Enter a username to join the chat.\033[0m")
    print("  (1–20 characters, spaces allowed)\n")
    while True:
        raw = input("  Username: ")
        name = sanitize_username(raw)
        if name:
            return name
        print("  ✗ Username cannot be empty — please try again.")
