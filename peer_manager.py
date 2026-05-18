"""
peer_manager.py — Active connection registry and broadcast
=========================================================
The PeerManager is the single source of truth for which peers are connected.

Each peer is identified by a stable peer_id = "ip:server_port".
We use the server port (learned from the handshake) rather than the ephemeral
TCP source port, so the same peer is always the same ID regardless of whether
we dialled them or they dialled us.

Thread-safety: all mutating operations on the peers dict hold an asyncio.Lock
so concurrent coroutines cannot observe a partially-updated registry.
"""

import asyncio
import dataclasses
from typing import Dict, List, Optional

from protocol import encode_msg
import display


@dataclasses.dataclass
class Peer:
    """Represents one live TCP connection to a remote peer."""
    peer_id:  str                       # "ip:server_port"  — stable identifier
    ip:       str                       # Remote IP address
    port:     int                       # Remote SERVER port (from handshake)
    username: str                       # Remote username (mutable via /setname)
    reader:   asyncio.StreamReader
    writer:   asyncio.StreamWriter


class PeerManager:
    """
    Registry of active peer connections with broadcast helpers.

    Lifecycle:
      add()       — register a new peer after handshake completes
      remove()    — remove on disconnect; returns the Peer for logging
      broadcast() — fan-out a message payload to every peer's writer
      send_to()   — unicast to a single peer
    """

    def __init__(self):
        self._peers: Dict[str, Peer] = {}   # peer_id -> Peer
        self._lock = asyncio.Lock()

    # ── Mutation ──────────────────────────────────────────────────────────────

    async def add(self, peer: Peer) -> None:
        """Register a new peer.  Silently replaces if peer_id already exists."""
        async with self._lock:
            self._peers[peer.peer_id] = peer

    async def remove(self, peer_id: str) -> Optional[Peer]:
        """
        Remove a peer by ID.
        Returns the removed Peer (for logging) or None if not found.
        """
        async with self._lock:
            return self._peers.pop(peer_id, None)

    def get_peer(self, peer_id: str) -> Optional[Peer]:
        """Return the Peer object for the given peer_id, or None if not found."""
        return self._peers.get(peer_id)

    # ── Queries ───────────────────────────────────────────────────────────────

    def get_all(self) -> List[Peer]:
        """Snapshot of all currently connected peers (list copy)."""
        return list(self._peers.values())

    def exists(self, peer_id: str) -> bool:
        """Return True if this peer_id is already registered."""
        return peer_id in self._peers

    def count(self) -> int:
        """Number of active connections."""
        return len(self._peers)

    def known_usernames(self) -> set:
        """Set of all usernames currently in use by connected peers."""
        return {p.username for p in self._peers.values()}

    def get_peer_by_username(self, username: str) -> Optional[Peer]:
        """Return the first Peer with the given username, or None if not found."""
        for peer in self._peers.values():
            if peer.username == username:
                return peer
        return None

    # ── Messaging ─────────────────────────────────────────────────────────────

    async def broadcast(self, payload: dict, exclude_id: Optional[str] = None) -> None:
        """
        Send a message to every connected peer.

        Parameters:
            payload     — dict to serialise and send
            exclude_id  — optional peer_id to skip (e.g. the message originator)

        Dead connections are detected on write failure and removed automatically.
        """
        data = encode_msg(payload)
        dead: List[str] = []

        for peer in self.get_all():
            if exclude_id is not None and peer.peer_id == exclude_id:
                continue
            try:
                peer.writer.write(data)
                await peer.writer.drain()
            except (ConnectionError, BrokenPipeError, OSError):
                dead.append(peer.peer_id)

        # Clean up dead connections discovered during this broadcast
        for pid in dead:
            removed = await self.remove(pid)
            if removed:
                display.print_system(
                    f"{removed.username} disconnected  ({removed.ip}:{removed.port})"
                )

    async def send_to(self, peer_id: str, payload: dict) -> bool:
        """
        Send to a single peer.
        Returns True on success, False if the peer is not found or write fails.
        """
        peer = self._peers.get(peer_id)
        if not peer:
            return False
        try:
            peer.writer.write(encode_msg(payload))
            await peer.writer.drain()
            return True
        except (ConnectionError, BrokenPipeError, OSError):
            await self.remove(peer_id)
            return False