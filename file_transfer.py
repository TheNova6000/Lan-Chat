"""
file_transfer.py — Chunked file send / receive over the peer mesh
=================================================================
Files are broken into CHUNK_SIZE (64 KB) pieces and broadcast to all peers
as a sequence of three message types:

  1. FILE_META   — announces the transfer: filename, total size, transfer_id
  2. FILE_CHUNK  — one 64-KB chunk, base64-encoded (JSON-safe)
  3. FILE_END    — signals completion; includes an MD5 checksum for integrity

Receiving side maintains an _incoming dict keyed by transfer_id.
Each entry holds an open file handle, a running MD5 digest, and byte counters.

Received files are saved to:  downloads/<filename>
If the filename already exists, a suffix _1, _2, … is appended to avoid
clobbering existing files.
"""

import asyncio
import base64
import hashlib
import os
import pathlib
import uuid
from typing import Dict, Any, Optional

from protocol import encode_msg, CHUNK_SIZE, MSG_FILE_META, MSG_FILE_CHUNK, MSG_FILE_END
import display

# ── Download directory ────────────────────────────────────────────────────────
DOWNLOADS_DIR = pathlib.Path("downloads")
DOWNLOADS_DIR.mkdir(exist_ok=True)

# Registry of in-progress incoming transfers: transfer_id → state dict
_incoming: Dict[str, Dict[str, Any]] = {}


# ══════════════════════════════════════════════════════════════════════════════
# SEND
# ══════════════════════════════════════════════════════════════════════════════

async def send_file(filepath: str, peer_manager, username: str) -> None:
    """
    Read a local file and broadcast it to all connected peers in chunks.

    Steps:
      1. Validate the path
      2. Announce the transfer with FILE_META
      3. Send data as FILE_CHUNK messages, yielding to the event loop between
         each chunk so chat messages are not blocked
      4. Finalise with FILE_END + MD5 checksum
    """
    path = pathlib.Path(os.path.expanduser(filepath))

    # ── Validation ────────────────────────────────────────────────────────────
    if not path.exists():
        display.print_error(f"File not found: {path}")
        return
    if not path.is_file():
        display.print_error(f"Path is not a regular file: {path}")
        return
    if peer_manager.count() == 0:
        display.print_error("No peers connected — nothing to send to.")
        return

    size        = path.stat().st_size
    filename    = path.name
    transfer_id = str(uuid.uuid4())

    display.print_file_progress(
        f"Sending '{filename}'  ({_human_size(size)})  to {peer_manager.count()} peer(s) …"
    )

    # ── 1. Announce ───────────────────────────────────────────────────────────
    await peer_manager.broadcast({
        "type":        MSG_FILE_META,
        "username":    username,
        "transfer_id": transfer_id,
        "filename":    filename,
        "size":        size,
    })

    # ── 2. Stream chunks ──────────────────────────────────────────────────────
    sent      = 0
    chunk_num = 0
    md5       = hashlib.md5()

    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(CHUNK_SIZE)
            if not chunk:
                break

            md5.update(chunk)
            encoded = base64.b64encode(chunk).decode("ascii")

            await peer_manager.broadcast({
                "type":        MSG_FILE_CHUNK,
                "transfer_id": transfer_id,
                "chunk_num":   chunk_num,
                "data":        encoded,
            })

            sent      += len(chunk)
            chunk_num += 1
            pct        = (sent / size * 100) if size else 100
            display.print_file_progress(f"  Progress: {pct:5.1f}%  ({_human_size(sent)} / {_human_size(size)})")

            # Yield so the event loop can service other tasks (incoming messages,
            # connection handling, etc.) between chunk sends.
            await asyncio.sleep(0)

    # ── 3. Finalise ───────────────────────────────────────────────────────────
    await peer_manager.broadcast({
        "type":         MSG_FILE_END,
        "transfer_id":  transfer_id,
        "checksum":     md5.hexdigest(),
        "total_chunks": chunk_num,
    })

    display.print_file_progress(f"  '{filename}' sent successfully ✓  (MD5: {md5.hexdigest()[:8]}…)")


# ══════════════════════════════════════════════════════════════════════════════
# RECEIVE  (called from the message dispatcher in main.py)
# ══════════════════════════════════════════════════════════════════════════════

def handle_file_meta(msg: dict) -> None:
    """
    Initialise state for an incoming file transfer.
    Opens the destination file and stores metadata in _incoming.
    """
    tid      = msg["transfer_id"]
    filename = msg.get("filename", "unknown_file")
    sender   = msg.get("username", "unknown")
    size     = msg.get("size", 0)

    save_path = _unique_path(DOWNLOADS_DIR / filename)

    try:
        fh = open(save_path, "wb")
    except OSError as e:
        display.print_error(f"Cannot open '{save_path}' for writing: {e}")
        return

    _incoming[tid] = {
        "filename":  filename,
        "sender":    sender,
        "size":      size,
        "save_path": save_path,
        "file":      fh,
        "received":  0,
        "md5":       hashlib.md5(),
        "chunks":    0,
    }

    display.print_file_progress(
        f"Incoming file '{filename}'  ({_human_size(size)})  from {sender} …"
        f"  → saving to downloads/"
    )


def handle_file_chunk(msg: dict) -> None:
    """
    Append one decoded chunk to the open file and update the MD5.
    Silently ignores chunks for unknown transfer IDs (e.g. arriving after
    an error caused us to drop the state).
    """
    tid   = msg.get("transfer_id")
    state = _incoming.get(tid)
    if not state:
        return

    try:
        raw = base64.b64decode(msg["data"])
    except Exception:
        display.print_error(f"Corrupt chunk for transfer {tid[:8]}…")
        return

    state["file"].write(raw)
    state["md5"].update(raw)
    state["received"] += len(raw)
    state["chunks"]   += 1

    pct = (state["received"] / state["size"] * 100) if state["size"] else 100
    display.print_file_progress(
        f"  Receiving '{state['filename']}' … {pct:5.1f}%"
        f"  ({_human_size(state['received'])} / {_human_size(state['size'])})"
    )


def handle_file_end(msg: dict) -> bool:
    """
    Close the file, verify the MD5 checksum, report result.
    Returns True if the transfer was completed successfully.
    """
    tid   = msg.get("transfer_id")
    state = _incoming.pop(tid, None)
    if not state:
        return False

    state["file"].close()
    actual   = state["md5"].hexdigest()
    expected = msg.get("checksum", "")

    if actual == expected:
        display.print_file_progress(
            f"  '{state['filename']}' saved to downloads/  ✓"
            f"  (from {state['sender']},  MD5 verified)"
        )
        return True
    else:
        display.print_error(
            f"  Checksum mismatch for '{state['filename']}' — file may be corrupt!\n"
            f"    expected {expected[:8]}…  got {actual[:8]}…"
        )
        return False


# ── Helpers ───────────────────────────────────────────────────────────────────

def _human_size(n: int) -> str:
    """Format byte count as a human-readable string."""
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n //= 1024
    return f"{n:.1f} TB"


def _unique_path(p: pathlib.Path) -> pathlib.Path:
    """
    If `p` does not exist, return it unchanged.
    Otherwise append _1, _2, … until a non-existent path is found.

    This prevents received files from silently overwriting existing ones.
    """
    if not p.exists():
        return p
    stem, suffix = p.stem, p.suffix
    i = 1
    while True:
        candidate = p.parent / f"{stem}_{i}{suffix}"
        if not candidate.exists():
            return candidate
        i += 1
