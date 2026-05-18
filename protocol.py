"""
protocol.py — Wire-level message framing and type constants
===========================================================
Every message on the wire is a length-prefixed JSON frame:

    ┌──────────────────┬─────────────────────────────────┐
    │  4-byte uint32   │   N bytes — UTF-8 JSON payload   │
    │  (big-endian)    │                                  │
    └──────────────────┴─────────────────────────────────┘

All application messages are dicts with at minimum a "type" field.
"""

import json
import struct
import asyncio
from typing import Optional

# ── Message type identifiers ──────────────────────────────────────────────────
MSG_HANDSHAKE   = "handshake"    # First message after TCP connection; carries username + server port
MSG_CHAT        = "chat"         # Ordinary text message
MSG_SYSTEM      = "system"       # Server-generated notifications (join / leave)
MSG_FILE_META   = "file_meta"    # Announces an incoming file: name, size, transfer_id
MSG_FILE_CHUNK  = "file_chunk"   # One chunk of raw file data (base64-encoded)
MSG_FILE_END    = "file_end"     # Signals the last chunk; includes MD5 checksum
MSG_NAME_CHANGE = "name_change"  # A peer changed their username
# Video call message types
MSG_VIDEO_OFFER = "video_offer"  # Initiate a video call
MSG_VIDEO_FRAME = "video_frame"  # Encoded video frame (JPEG base64)
MSG_VIDEO_ANSWER = "video_answer" # Accept a video call
MSG_VIDEO_HANGUP = "video_hangup" # End a video call

PROTOCOL_VERSION = "1.0"

# Chunked file transfer: 64 KB per chunk keeps messages reasonably sized while
# still being efficient for LAN bandwidth.
CHUNK_SIZE = 65_536   # 64 KB


# ── Encode / decode ───────────────────────────────────────────────────────────

def encode_msg(payload: dict) -> bytes:
    """
    Serialise a dict into a length-prefixed JSON frame.

    Returns: 4-byte big-endian length header + UTF-8 JSON body.
    """
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    return struct.pack(">I", len(body)) + body


async def read_msg(reader: asyncio.StreamReader) -> Optional[dict]:
    """
    Read exactly one framed message from an asyncio StreamReader.

    Returns None on:
      • EOF / peer disconnect
      • Malformed frame (bad length, invalid JSON, encoding error)
      • Messages larger than 50 MB (guard against memory exhaustion)
    """
    try:
        header = await reader.readexactly(4)
        (length,) = struct.unpack(">I", header)

        if length == 0 or length > 50 * 1_024 * 1_024:
            return None                         # Reject empty or oversized frames

        body = await reader.readexactly(length)
        return json.loads(body.decode("utf-8"))

    except (asyncio.IncompleteReadError,   # Peer closed connection mid-frame
            json.JSONDecodeError,          # Not valid JSON
            struct.error,                  # Header parse failure
            UnicodeDecodeError,            # Bad UTF-8
            ConnectionError):
        return None
