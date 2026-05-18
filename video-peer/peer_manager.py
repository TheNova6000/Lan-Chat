"""
peer_manager.py — Manages peer connections for ASCII video call
Handles UDP-based peer discovery and frame transmission.
"""

import asyncio
import json
import socket
import time
from typing import Dict, Set, Tuple, Optional
from dataclasses import dataclass, field

@dataclass
class PeerInfo:
    """Information about a connected peer."""
    addr: Tuple[str, int]  # (ip, port)
    username: str
    last_seen: float = field(default_factory=time.time)

class VideoPeerManager:
    """Manages peer connections and frame transmission for video call."""
    
    def __init__(self, username: str, port: int, display_callback=None):
        self.username = username
        self.port = port
        self.peers: Dict[str, PeerInfo] = {}  # peer_id -> PeerInfo
        self.running = False
        self.transport: Optional[asyncio.DatagramTransport] = None
        self.frame_queue: asyncio.Queue = asyncio.Queue()
        self.display_callback = display_callback  # Callback to send frames to display
        
        # UDP configuration
        self.broadcast_port = port + 1  # Use different port for discovery
        self.discovery_interval = 5.0  # seconds
        self.peer_timeout = 15.0  # seconds
        
        # Local network info
        self.local_ip = self._get_local_ip()
    
    def _get_local_ip(self) -> str:
        """Get local IP address."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "127.0.0.1"
    
    def _make_peer_id(self, ip: str, port: int) -> str:
        """Create unique peer identifier."""
        return f"{ip}:{port}"
    
    async def start(self):
        """Start the peer manager."""
        self.running = True
        
        # Create UDP socket
        loop = asyncio.get_running_loop()
        
        # Socket for sending/receiving frames and discovery
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except AttributeError:
            pass  # Windows doesn't have SO_REUSEPORT
        
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.setblocking(False)
        sock.bind((self.local_ip, self.port))
        
        self.transport, _ = await loop.create_datagram_endpoint(
            lambda: VideoProtocol(self),
            sock=sock
        )
        
        # Start background tasks
        self.discovery_task = asyncio.create_task(self._discovery_loop())
        self.cleanup_task = asyncio.create_task(self._cleanup_loop())
        self.sender_task = asyncio.create_task(self._frame_sender())
        
        print(f"[VIDEO] Peer manager started on {self.local_ip}:{self.port}")
        print(f"[VIDEO] Discovery port: {self.local_ip}:{self.broadcast_port}")
    
    async def stop(self):
        """Stop the peer manager."""
        self.running = False
        
        # Cancel tasks
        for task in [getattr(self, 'discovery_task', None), 
                     getattr(self, 'cleanup_task', None),
                     getattr(self, 'sender_task', None)]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        
        # Close transport
        if self.transport:
            self.transport.close()
    
    async def _discovery_loop(self):
        """Periodically broadcast peer presence."""
        while self.running:
            await self._broadcast_presence()
            await asyncio.sleep(self.discovery_interval)
    
    async def _broadcast_presence(self):
        """Broadcast our presence to the local network."""
        if not self.transport:
            return
            
        message = {
            "type": "presence",
            "username": self.username,
            "port": self.port
        }
        
        data = json.dumps(message).encode('utf-8')
        
        # Broadcast to local network
        try:
            self.transport.sendto(data, ('255.255.255.255', self.broadcast_port))
        except Exception as e:
            print(f"[VIDEO] Discovery broadcast error: {e}")
    
    async def _cleanup_loop(self):
        """Remove stale peers."""
        while self.running:
            now = time.time()
            to_remove = []
            
            for peer_id, peer_info in self.peers.items():
                if now - peer_info.last_seen > self.peer_timeout:
                    to_remove.append(peer_id)
            
            for peer_id in to_remove:
                peer_info = self.peers.pop(peer_id)
                print(f"[VIDEO] Peer timed out: {peer_info.username} ({peer_info.addr[0]})")
            
            await asyncio.sleep(5.0)
    
    async def _frame_sender(self):
        """Send frames to all connected peers."""
        while self.running:
            try:
                # Get frame from queue (with timeout to allow checking self.running)
                frame_data = await asyncio.wait_for(self.frame_queue.get(), timeout=1.0)
                
                if not self.peers:
                    continue
                
                # Prepare message
                message = {
                    "type": "frame",
                    "username": self.username,
                    "frame_id": frame_data["frame_id"],
                    "data": frame_data["data"]
                }
                
                data = json.dumps(message).encode('utf-8')
                
                # Send to all peers
                for peer_info in self.peers.values():
                    try:
                        self.transport.sendto(data, peer_info.addr)
                    except Exception as e:
                        print(f"[VIDEO] Failed to send frame to {peer_info.username}: {e}")
                        
            except asyncio.TimeoutError:
                continue  # Check self.running again
            except Exception as e:
                if self.running:  # Only log if we're still supposed to be running
                    print(f"[VIDEO] Frame sender error: {e}")
    
    def handle_message(self, data: bytes, addr: Tuple[str, int]):
        """Handle incoming UDP message."""
        try:
            message = json.loads(data.decode('utf-8'))
            msg_type = message.get("type")
            
            if msg_type == "presence":
                self._handle_presence(message, addr)
            elif msg_type == "frame":
                self._handle_frame(message, addr)
                
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            print(f"[VIDEO] Invalid message from {addr}: {e}")
        except Exception as e:
            print(f"[VIDEO] Message handling error from {addr}: {e}")
    
    def _handle_presence(self, message: dict, addr: Tuple[str, int]):
        """Handle peer presence announcement."""
        peer_ip, peer_port = addr
        username = message.get("username", "unknown")
        peer_port_from_msg = message.get("port", peer_port)
        
        # Ignore ourselves
        if peer_ip == self.local_ip and peer_port_from_msg == self.port:
            return
        
        peer_id = self._make_peer_id(peer_ip, peer_port_from_msg)
        now = time.time()
        
        if peer_id in self.peers:
            # Update existing peer
            self.peers[peer_id].last_seen = now
            self.peers[peer_id].username = username  # Update username if changed
        else:
            # New peer
            peer_info = PeerInfo(
                addr=(peer_ip, peer_port_from_msg),
                username=username,
                last_seen=now
            )
            self.peers[peer_id] = peer_info
            print(f"[VIDEO] New peer discovered: {username} at {peer_ip}:{peer_port_from_msg}")
    
    def _handle_frame(self, message: dict, addr: Tuple[str, int]):
        """Handle incoming video frame."""
        peer_ip, peer_port = addr
        username = message.get("username", "unknown")
        frame_data = message.get("data")
        frame_id = message.get("frame_id", 0)
        
        # Update peer last seen
        peer_id = self._make_peer_id(peer_ip, peer_port)
        if peer_id in self.peers:
            self.peers[peer_id].last_seen = time.time()
        
        # Send frame to display if callback exists
        if frame_data and self.display_callback:
            try:
                # Add username info to frame for display
                framed_with_username = f"[{username}]\n{frame_data}"
                self.display_callback(framed_with_username)
            except Exception as e:
                print(f"[VIDEO] Error sending frame to display: {e}")
    
    def queue_frame(self, frame_data: str, frame_id: int):
        """Queue a frame for transmission."""
        if self.running:
            try:
                self.frame_queue.put_nowait({
                    "data": frame_data,
                    "frame_id": frame_id
                })
            except asyncio.QueueFull:
                pass  # Drop frame if queue is full
    
    def get_peers(self) -> Dict[str, PeerInfo]:
        """Get current peers."""
        return self.peers.copy()

class VideoProtocol(asyncio.DatagramProtocol):
    """UDP protocol handler for video peer manager."""
    
    def __init__(self, peer_manager: VideoPeerManager):
        self.peer_manager = peer_manager
    
    def datagram_received(self, data: bytes, addr: Tuple[str, int]):
        self.peer_manager.handle_message(data, addr)
    
    def error_received(self, exc):
        print(f"[VIDEO] UDP error received: {exc}")
    
    def connection_lost(self, exc):
        print(f"[VIDEO] UDP connection lost: {exc}")