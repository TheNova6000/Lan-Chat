"""
main.py — LAN Group Chat  (v4 — video call integration fixed)
=============================================================
Fixes in this version
---------------------
1. MISSING cmd_videocall()      — was in the dispatch table but never defined.
   Now implemented: /videocall <username> starts a call with a named peer.

2. MISSING cmd_cancelvideo()    — was in dispatch table but never defined.
   Now implemented: /cancelvideo ends the current/all active video calls.

3. MISSING _on_video_frame_received() — passed as callback to VideoCall but
   never defined on ChatApp. Now defined (currently a no-op hook; the frame
   is already displayed inside video.py via cv2.imshow).

4. MISSING _on_video_call_ended() — same issue. Now defined and cleans up
   the _video_calls registry when a call ends from either side.

5. DISPATCH STRUCTURE — video message types were nested inside the
   `else` branch of `elif mtype == MSG_NAME_CHANGE`, which accidentally
   worked but was fragile. Restructured as flat elif chain so every type
   is an explicit top-level branch.

6. VIDEO CLEANUP ON EXIT — cmd_exit() now calls video.end_all_video_calls()
   so webcam and windows are released before the process ends.
"""

import asyncio
import datetime
import os
import socket
import sys
import argparse
from typing import Optional, Set, Dict

from protocol import (
    encode_msg, read_msg,
    MSG_HANDSHAKE, MSG_CHAT, MSG_SYSTEM,
    MSG_FILE_META, MSG_FILE_CHUNK, MSG_FILE_END, MSG_NAME_CHANGE,
    MSG_VIDEO_OFFER, MSG_VIDEO_FRAME, MSG_VIDEO_ANSWER, MSG_VIDEO_HANGUP,
)
from identity import sanitize_username, make_unique, colorize, prompt_username
from peer_manager import PeerManager, Peer
import file_transfer as ft
import display
import diagnostics
from diagnostics import Src, run_preflight
from discovery import start_discovery, DiscoveryService
import video


# ── IP comparison helper ──────────────────────────────────────────────────────

def _ip_tuple(ip: str):
    """
    Convert "a.b.c.d" -> (a, b, c, d) as integers for correct numeric ordering.

    String comparison breaks when octets have different digit counts:
      "10.247.65.100" > "10.247.65.99"  ->  False  (string, wrong!)
      (10,247,65,100) > (10,247,65,99)  ->  True   (numeric, correct)
    """
    try:
        return tuple(int(x) for x in ip.split("."))
    except (ValueError, AttributeError):
        return (0, 0, 0, 0)


# ==============================================================================
class ChatApp:
    def __init__(self, username: str, port: int):
        self.username   = username
        self.port       = port
        self.pm         = PeerManager()
        self._running   = True
        self._discovery: Optional[DiscoveryService] = None

        # peer_ids currently being dialled -- prevents parallel duplicate dials
        self._connecting_to: Set[str] = set()

        # Active video calls: peer_username -> VideoCall
        self._video_calls: Dict[str, video.VideoCall] = {}

    # -------------------------------------------------------------------------
    # Network utilities
    # -------------------------------------------------------------------------

    @staticmethod
    def local_ip() -> str:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "127.0.0.1"

    # -------------------------------------------------------------------------
    # TCP server
    # -------------------------------------------------------------------------

    async def start_server(self) -> None:
        try:
            server = await asyncio.start_server(
                self._on_incoming_connection,
                host="0.0.0.0",
                port=self.port,
            )
        except OSError as e:
            diagnostics.err(Src.STARTUP, f"Cannot bind TCP server on port {self.port}", e)
            raise SystemExit(1)

        addrs = [str(s.getsockname()) for s in server.sockets]
        display.print_system(f"Server listening on {', '.join(addrs)}")
        async with server:
            await server.serve_forever()

    async def _on_incoming_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer_addr = writer.get_extra_info("peername")
        peer_ip   = peer_addr[0] if peer_addr else "unknown"
        diagnostics.info(Src.TCP_IN, f"Incoming TCP connection from {peer_ip}")
        await self._send_handshake(writer)
        await self._finish_handshake(reader, writer, peer_ip)

    # -------------------------------------------------------------------------
    # Outgoing connection
    # -------------------------------------------------------------------------

    async def connect_to_peer(self, ip: str, port: int) -> None:
        peer_id = f"{ip}:{port}"

        if ip == self.local_ip() and port == self.port:
            diagnostics.warn(Src.TCP_OUT, "Ignoring attempt to connect to ourselves.")
            return

        if diagnostics.is_likely_gateway(ip):
            diagnostics.warn(
                Src.TCP_OUT,
                f"Skipping {ip} -- looks like a router/gateway, not a peer.\n"
                f"         If this IS a real peer, connect manually: /connect {ip} {port}"
            )
            return

        if self.pm.exists(peer_id):
            diagnostics.info(Src.TCP_OUT, f"Already connected to {peer_id} -- skipping.")
            return

        if peer_id in self._connecting_to:
            diagnostics.info(Src.TCP_OUT, f"Already dialling {peer_id} -- skipping duplicate.")
            return

        # Numeric IP tie-break: higher IP defers 2 s so lower-IP peer dials first
        my_tuple   = _ip_tuple(self.local_ip())
        peer_tuple = _ip_tuple(ip)

        if my_tuple > peer_tuple:
            diagnostics.info(
                Src.TCP_OUT,
                f"Tie-break: our IP {self.local_ip()} ({my_tuple}) > "
                f"peer IP {ip} ({peer_tuple}) -- "
                "waiting 2 s for the other side to connect to us first ..."
            )
            await asyncio.sleep(2.0)

            if self.pm.exists(peer_id):
                diagnostics.info(Src.TCP_OUT, f"Peer {peer_id} connected to us during the wait -- done.")
                return

            diagnostics.info(Src.TCP_OUT, f"Peer {peer_id} did not connect during the 2 s wait -- dialling them now ...")

        self._connecting_to.add(peer_id)
        try:
            await self._dial_with_retry(ip, port, peer_id)
        finally:
            self._connecting_to.discard(peer_id)

    # -------------------------------------------------------------------------
    # Dial with retry
    # -------------------------------------------------------------------------

    async def _dial_with_retry(self, ip: str, port: int, peer_id: str) -> None:
        """Up to 2 TCP connection attempts, 3 s apart, with full handshake."""
        MAX_ATTEMPTS = 2

        for attempt in range(1, MAX_ATTEMPTS + 1):
            diagnostics.info(Src.TCP_OUT, f"Dialling {ip}:{port} (attempt {attempt}/{MAX_ATTEMPTS}) ...")

            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(ip, port),
                    timeout=6.0,
                )
            except asyncio.TimeoutError:
                if attempt < MAX_ATTEMPTS:
                    diagnostics.warn(
                        Src.TCP_OUT,
                        f"Attempt {attempt} to {ip}:{port} timed out -- retrying in 3 s ..."
                    )
                    await asyncio.sleep(3.0)
                    if self.pm.exists(peer_id):
                        diagnostics.info(Src.TCP_OUT, f"Peer {peer_id} connected to us during retry wait -- done.")
                        return
                    continue
                diagnostics.err(
                    Src.TCP_OUT,
                    f"All {MAX_ATTEMPTS} connection attempts to {ip}:{port} timed out.\n"
                    f"         1. Windows Firewall -- run as Admin on {ip}:\n"
                    f"              netsh advfirewall firewall add rule "
                    f"name=\"LAN Chat\" dir=in action=allow protocol=TCP localport={port}\n"
                    f"         2. Same WiFi -- both should show 10.x.x.x addresses (run ipconfig)\n"
                    f"         3. App running -- they should see 'Server listening on'",
                    asyncio.TimeoutError(),
                )
                return

            except ConnectionRefusedError as e:
                diagnostics.err(
                    Src.TCP_OUT,
                    f"Connection to {ip}:{port} REFUSED -- port {port} is closed on that machine.\n"
                    f"         Run this ONCE as Administrator on {ip}:\n"
                    f"           netsh advfirewall firewall add rule "
                    f"name=\"LAN Chat\" dir=in action=allow protocol=TCP localport={port}",
                    e,
                )
                return

            except OSError as e:
                diagnostics.err(Src.TCP_OUT, f"OS error connecting to {ip}:{port}", e, verbose=True)
                return

            # Read server handshake
            try:
                msg = await asyncio.wait_for(read_msg(reader), timeout=5.0)
            except asyncio.TimeoutError:
                diagnostics.err(
                    Src.HANDSHAKE,
                    f"TCP connected to {ip}:{port} but no handshake within 5 s.",
                    asyncio.TimeoutError(),
                )
                writer.close()
                return
            except Exception as e:
                diagnostics.err(Src.HANDSHAKE, f"Error reading handshake from {ip}:{port}", e, verbose=True)
                writer.close()
                return

            if not msg or msg.get("type") != MSG_HANDSHAKE:
                diagnostics.err(
                    Src.HANDSHAKE,
                    f"Unexpected first message from {ip}:{port}: {str(msg)[:120]}"
                )
                writer.close()
                return

            peer_server_port = msg["port"]
            peer_username    = msg["username"]
            real_peer_id     = f"{ip}:{peer_server_port}"

            if self.pm.exists(real_peer_id):
                diagnostics.info(Src.HANDSHAKE, f"Peer {real_peer_id} already registered -- closing duplicate.")
                writer.close()
                return

            known = self.pm.known_usernames() | {self.username}
            if peer_username in known:
                new_name = make_unique(peer_username, known)
                diagnostics.warn(Src.HANDSHAKE, f"Username '{peer_username}' taken -- will appear as '{new_name}'")
                peer_username = new_name

            try:
                await self._send_handshake(writer)
            except (ConnectionError, OSError) as e:
                diagnostics.err(Src.HANDSHAKE, f"Failed to send handshake to {ip}:{port}", e)
                writer.close()
                return

            peer = Peer(
                peer_id=real_peer_id,
                ip=ip,
                port=peer_server_port,
                username=peer_username,
                reader=reader,
                writer=writer,
            )
            await self.pm.add(peer)
            display.print_system(f"Connected to {colorize(peer_username)} at {ip}:{peer_server_port}")
            asyncio.ensure_future(self._peer_read_loop(peer))
            return  # success

    # -------------------------------------------------------------------------
    # Handshake helpers
    # -------------------------------------------------------------------------

    async def _send_handshake(self, writer: asyncio.StreamWriter) -> None:
        writer.write(encode_msg({
            "type":     MSG_HANDSHAKE,
            "username": self.username,
            "port":     self.port,
        }))
        await writer.drain()

    async def _finish_handshake(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        peer_ip: str,
    ) -> None:
        try:
            msg = await asyncio.wait_for(read_msg(reader), timeout=5.0)
        except asyncio.TimeoutError:
            diagnostics.err(Src.HANDSHAKE, f"Handshake timeout from {peer_ip} -- closing.", asyncio.TimeoutError())
            writer.close()
            return
        except Exception as e:
            diagnostics.err(Src.HANDSHAKE, f"Error reading handshake from {peer_ip}", e, verbose=True)
            writer.close()
            return

        if not msg or msg.get("type") != MSG_HANDSHAKE:
            diagnostics.err(Src.HANDSHAKE, f"Bad handshake from {peer_ip}: {str(msg)[:120]}")
            writer.close()
            return

        peer_port     = msg["port"]
        peer_username = msg["username"]
        peer_id       = f"{peer_ip}:{peer_port}"

        if self.pm.exists(peer_id):
            diagnostics.info(Src.HANDSHAKE, f"Duplicate incoming from {peer_id} -- closing extra socket.")
            writer.close()
            return

        known = self.pm.known_usernames() | {self.username}
        if peer_username in known:
            new_name = make_unique(peer_username, known)
            diagnostics.warn(Src.HANDSHAKE, f"Username '{peer_username}' taken -- will appear as '{new_name}'")
            peer_username = new_name

        peer = Peer(
            peer_id=peer_id,
            ip=peer_ip,
            port=peer_port,
            username=peer_username,
            reader=reader,
            writer=writer,
        )
        await self.pm.add(peer)
        display.print_system(f"{colorize(peer_username)} joined  ({peer_ip}:{peer_port})")

        await self.pm.broadcast(
            {"type": MSG_SYSTEM, "content": f"{peer_username} joined the chat"},
            exclude_id=peer_id,
        )
        asyncio.ensure_future(self._peer_read_loop(peer))

    # -------------------------------------------------------------------------
    # Per-peer receive loop
    # -------------------------------------------------------------------------

    async def _peer_read_loop(self, peer: Peer) -> None:
        diagnostics.info(Src.PEER_LOOP, f"Read loop started for {peer.username} ({peer.peer_id})")
        try:
            while self._running:
                msg = await read_msg(peer.reader)
                if msg is None:
                    break
                await self._dispatch(msg, peer)
        except Exception as e:
            diagnostics.exc_trace(Src.PEER_LOOP, f"read loop for {peer.peer_id}", e)
        finally:
            removed = await self.pm.remove(peer.peer_id)
            if removed:
                display.print_system(f"{peer.username} left the chat")
                await self.pm.broadcast({
                    "type":    MSG_SYSTEM,
                    "content": f"{peer.username} left the chat",
                })
                try:
                    peer.writer.close()
                    await peer.writer.wait_closed()
                except Exception:
                    pass

    # -------------------------------------------------------------------------
    # Message dispatcher -- flat elif chain, no nesting
    # -------------------------------------------------------------------------

    async def _dispatch(self, msg: dict, sender: Peer) -> None:
        """
        Route one incoming message to the appropriate handler.

        Every message type is a top-level elif branch. Previously, video
        types were nested inside the else-of-name_change, which was
        confusing and caused unknown types to fall into video handling.
        """
        mtype = msg.get("type")

        if mtype == MSG_CHAT:
            display.print_chat(
                msg.get("username", sender.username),
                msg.get("content", ""),
                msg.get("timestamp", ""),
            )

        elif mtype == MSG_SYSTEM:
            display.print_system(msg.get("content", ""))

        elif mtype == MSG_FILE_META:
            ft.handle_file_meta(msg)

        elif mtype == MSG_FILE_CHUNK:
            ft.handle_file_chunk(msg)

        elif mtype == MSG_FILE_END:
            ft.handle_file_end(msg)

        elif mtype == MSG_NAME_CHANGE:
            old_name = msg.get("old", sender.username)
            new_name = msg.get("new", sender.username)
            sender.username = new_name
            display.print_system(f"{old_name} is now known as {colorize(new_name)}")

        elif mtype == MSG_VIDEO_OFFER:
            await self._handle_video_offer(msg, sender)

        elif mtype == MSG_VIDEO_ANSWER:
            await self._handle_video_answer(msg, sender)

        elif mtype == MSG_VIDEO_FRAME:
            self._handle_video_frame(msg, sender)

        elif mtype == MSG_VIDEO_HANGUP:
            await self._handle_video_hangup(msg, sender)

        else:
            diagnostics.warn(
                Src.PEER_LOOP,
                f"Unknown message type '{mtype}' from {sender.username} -- ignored."
            )

    # -------------------------------------------------------------------------
    # Video message handlers  (called from _dispatch)
    # -------------------------------------------------------------------------

    async def _handle_video_offer(self, msg: dict, sender: Peer) -> None:
        """Remote peer wants to start a video call with us."""
        peer_username = msg.get("username", sender.username)
        display.print_system(f"[VIDEO] Incoming call from {colorize(peer_username)} -- accepting ...")

        vc = self._get_or_create_video_call(peer_username)
        vc.handle_incoming_message(msg)

    async def _handle_video_answer(self, msg: dict, sender: Peer) -> None:
        """Remote peer responded to our video offer."""
        peer_username = msg.get("username", sender.username)
        accepted      = msg.get("accepted", False)

        vc = self._video_calls.get(peer_username)
        if vc is None:
            vc = self._get_or_create_video_call(peer_username)

        vc.handle_incoming_message(msg)

        if not accepted:
            display.print_system(f"[VIDEO] {colorize(peer_username)} rejected the call.")
            self._video_calls.pop(peer_username, None)

    def _handle_video_frame(self, msg: dict, sender: Peer) -> None:
        """
        Incoming video frame -- decoded and displayed inside VideoCall.
        Not async because cv2.imshow must not be awaited.
        """
        peer_username = msg.get("username", sender.username)
        vc = self._video_calls.get(peer_username)
        if vc is None:
            vc = self._get_or_create_video_call(peer_username)
        vc.handle_incoming_message(msg)

    async def _handle_video_hangup(self, msg: dict, sender: Peer) -> None:
        """Remote peer ended the call."""
        peer_username = msg.get("username", sender.username)
        display.print_system(f"[VIDEO] {colorize(peer_username)} ended the call.")

        vc = self._video_calls.pop(peer_username, None)
        if vc:
            vc.handle_incoming_message(msg)

    # -------------------------------------------------------------------------
    # Video call factory / callbacks
    # -------------------------------------------------------------------------

    def _get_or_create_video_call(self, peer_username: str) -> "video.VideoCall":
        """Return an existing VideoCall or create a new one with bound callbacks."""
        if peer_username not in self._video_calls:
            self._video_calls[peer_username] = video.VideoCall(
                peer_username=peer_username,
                peer_manager=self.pm,
                local_username=self.username,
                on_frame_received=self._on_video_frame_received,
                on_call_ended=self._on_video_call_ended,
            )
        return self._video_calls[peer_username]

    def _on_video_frame_received(self, peer_username: str, frame) -> None:
        """
        Called by VideoCall when a decoded frame arrives.
        The frame is already displayed via cv2.imshow inside VideoCall.
        This hook is a placeholder for recording or further processing.
        """
        pass  # no-op: display already happens inside VideoCall

    def _on_video_call_ended(self, peer_username: str) -> None:
        """
        Called by VideoCall when the call ends (hangup, webcam error, etc.).
        Removes the call from the registry and prints a status line.
        """
        removed = self._video_calls.pop(peer_username, None)
        if removed:
            display.print_system(f"[VIDEO] Call with {colorize(peer_username)} ended.")

    # -------------------------------------------------------------------------
    # Chat send
    # -------------------------------------------------------------------------

    async def send_chat(self, text: str) -> None:
        if not text.strip():
            return
        if self.pm.count() == 0:
            display.print_info("No peers connected yet.  Use /connect <ip> <port> to join someone.")
            return
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        payload = {
            "type":      MSG_CHAT,
            "username":  self.username,
            "content":   text,
            "timestamp": ts,
        }
        await self.pm.broadcast(payload)
        display.print_chat(self.username, text, ts)

    # -------------------------------------------------------------------------
    # Command handlers
    # -------------------------------------------------------------------------

    async def cmd_connect(self, args: str) -> None:
        args = args.strip()
        ip, port_str = "", ""

        if args:
            if ":" in args:
                parts = args.rsplit(":", 1)
                ip, port_str = parts[0].strip(), parts[1].strip()
            else:
                parts = args.split()
                if len(parts) >= 2:
                    ip, port_str = parts[0], parts[1]
                else:
                    ip = parts[0]

        if not ip:
            ip = (await self._async_input("  Peer IP address : ")).strip()
        if not port_str:
            port_str = (await self._async_input("  Peer port       : ")).strip()

        if not _is_valid_ip(ip):
            display.print_error(f"Invalid IP address: '{ip}'")
            return
        try:
            port = int(port_str)
            if not (1 <= port <= 65535):
                raise ValueError
        except ValueError:
            display.print_error(f"Invalid port: '{port_str}' (must be 1-65535)")
            return

        await self.connect_to_peer(ip, port)

    async def cmd_peers(self) -> None:
        peers = self.pm.get_all()
        if not peers:
            display.print_info("No connected peers.  Use /connect to find someone.")
            return
        display.print_info(f"Connected peers ({len(peers)}):")
        for p in peers:
            display.print_info(f"  .  {colorize(p.username):30s}  {p.ip}:{p.port}")

    async def cmd_myip(self) -> None:
        ip = self.local_ip()
        display.print_info(
            f"  Your local IP  : {ip}\n"
            f"  Your port      : {self.port}\n"
            f"  Share this     : /connect {ip} {self.port}"
        )

    async def cmd_sendfile(self, args: str) -> None:
        path = args.strip()
        if not path:
            path = (await self._async_input("  File path: ")).strip()
        await ft.send_file(path, self.pm, self.username)

    async def cmd_help(self) -> None:
        display.print_help()

    async def cmd_name(self) -> None:
        display.print_info(f"  Your username: {colorize(self.username)}")

    async def cmd_setname(self, args: str) -> None:
        new_name = sanitize_username(args)
        if not new_name:
            display.print_error("Usage: /setname <newname>")
            return
        if new_name == self.username:
            display.print_info("That is already your username.")
            return
        taken = self.pm.known_usernames()
        if new_name in taken:
            display.print_error(f"'{new_name}' is already used by a connected peer.")
            return

        old_name      = self.username
        self.username = new_name
        display.set_prompt(f"{colorize(self.username)} > ")
        display.print_system(f"You are now known as {colorize(new_name)}")

        await self.pm.broadcast({"type": MSG_NAME_CHANGE, "old": old_name, "new": new_name})

        if self._discovery:
            self._discovery.update_username(new_name)
            self._discovery.announce_now()

    async def cmd_videocall(self, args: str) -> None:
        """
        /videocall <username>  (alias: /vc <username>)
        Start a video call with a connected peer.
        Opens the webcam, sends MSG_VIDEO_OFFER, and displays both video feeds.
        """
        peer_username = args.strip()

        if not peer_username:
            peers = self.pm.get_all()
            if not peers:
                display.print_error("No connected peers to call.")
                return
            display.print_info("Usage: /videocall <username>   (or /vc <username>)")
            display.print_info("Connected peers you can call:")
            for p in peers:
                display.print_info(f"  .  {colorize(p.username)}")
            return

        peer = self.pm.get_peer_by_username(peer_username)
        if peer is None:
            display.print_error(
                f"No connected peer named '{peer_username}'.\n"
                "  Use /peers to see who is connected."
            )
            return

        if peer_username in self._video_calls:
            display.print_info(f"Already in a video call with {colorize(peer_username)}.")
            return

        display.print_system(f"[VIDEO] Calling {colorize(peer_username)} ...")
        vc = self._get_or_create_video_call(peer_username)

        success = vc.start_call()
        if not success:
            display.print_error(
                f"[VIDEO] Could not start call with {peer_username}.\n"
                "  Make sure your webcam is connected and not in use by another app."
            )
            self._video_calls.pop(peer_username, None)

    async def cmd_cancelvideo(self) -> None:
        """
        /cancelvideo  (alias: /hangup)
        End all active video calls and release the webcam.
        """
        if not self._video_calls:
            display.print_info("[VIDEO] No active video calls.")
            return

        for peer_username in list(self._video_calls.keys()):
            vc = self._video_calls.pop(peer_username, None)
            if vc:
                vc.stop_call()
                display.print_system(f"[VIDEO] Ended call with {colorize(peer_username)}.")

        video.end_all_video_calls()  # clean up global registry too

    async def cmd_exit(self) -> None:
        display.print_system("Shutting down ...")

        # Release webcam and close video windows before closing sockets
        video.end_all_video_calls()

        await self.pm.broadcast({
            "type":    MSG_SYSTEM,
            "content": f"{self.username} has left the chat",
        })
        self._running = False
        if self._discovery:
            self._discovery.stop()
        for peer in self.pm.get_all():
            try:
                peer.writer.close()
            except Exception:
                pass
        raise SystemExit(0)

    # -------------------------------------------------------------------------
    # Auto-discovery callback
    # -------------------------------------------------------------------------

    async def _on_peer_discovered(self, ip: str, tcp_port: int, username: str) -> None:
        if ip == self.local_ip() and tcp_port == self.port:
            return
        if diagnostics.is_likely_gateway(ip):
            return
        peer_id = f"{ip}:{tcp_port}"
        if self.pm.exists(peer_id) or peer_id in self._connecting_to:
            return

        display.print_system(f"Auto-discovered {colorize(username)} at {ip}:{tcp_port} -- connecting ...")
        await self.connect_to_peer(ip, tcp_port)

    # -------------------------------------------------------------------------
    # Input loop
    # -------------------------------------------------------------------------

    async def _async_input(self, prompt: str = "") -> str:
        loop = asyncio.get_event_loop()
        if prompt:
            sys.stdout.write(prompt)
            sys.stdout.flush()
        line = await loop.run_in_executor(None, sys.stdin.readline)
        return line.rstrip("\n")

    async def command_loop(self) -> None:
        display.set_prompt(f"{colorize(self.username)} > ")

        while self._running:
            try:
                line = await self._async_input(f"\033[96m{self.username}\033[0m > ")
            except (EOFError, KeyboardInterrupt):
                await self.cmd_exit()
                return

            line = line.strip()
            if not line:
                continue
            await self._handle_line(line)

    async def _handle_line(self, line: str) -> None:
        if not line.startswith("/"):
            await self.send_chat(line)
            return

        cmd, _, args = line[1:].partition(" ")
        cmd = cmd.lower()

        dispatch = {
            "connect":     lambda: self.cmd_connect(args),
            "peers":       lambda: self.cmd_peers(),
            "myip":        lambda: self.cmd_myip(),
            "sendfile":    lambda: self.cmd_sendfile(args),
            "sf":          lambda: self.cmd_sendfile(args),
            "name":        lambda: self.cmd_name(),
            "setname":     lambda: self.cmd_setname(args),
            "help":        lambda: self.cmd_help(),
            "exit":        lambda: self.cmd_exit(),
            "quit":        lambda: self.cmd_exit(),
            "videocall":   lambda: self.cmd_videocall(args),
            "vc":          lambda: self.cmd_videocall(args),   # shorthand
            "cancelvideo": lambda: self.cmd_cancelvideo(),
            "hangup":      lambda: self.cmd_cancelvideo(),     # alias
        }

        handler = dispatch.get(cmd)
        if handler:
            await handler()
        else:
            display.print_error(f"Unknown command: /{cmd}   (type /help for a list)")

    # -------------------------------------------------------------------------
    # Bootstrap
    # -------------------------------------------------------------------------

    async def run(self) -> None:
        display.print_banner()
        display.print_system(
            f"Logged in as {colorize(self.username)}  |  "
            f"IP: {self.local_ip()}  |  Port: {self.port}"
        )

        await run_preflight(self.port)

        try:
            self._discovery = await start_discovery(
                my_username=self.username,
                my_tcp_port=self.port,
                on_peer_discovered=self._on_peer_discovered,
            )
            display.print_system("Auto-discovery active -- peers on the same WiFi will join automatically")
        except OSError as e:
            diagnostics.err(Src.STARTUP, "UDP discovery unavailable -- use /connect <ip> <port> manually", e)

        display.print_info("Type /help for commands, or just start typing!\n")

        await asyncio.gather(
            self.start_server(),
            self.command_loop(),
        )


# ── Helpers ───────────────────────────────────────────────────────────────────

def _is_valid_ip(ip: str) -> bool:
    parts = ip.split(".")
    if len(parts) != 4:
        return False
    try:
        return all(0 <= int(p) <= 255 for p in parts)
    except ValueError:
        return False


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="LAN Group Chat -- P2P messaging over local WiFi",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python main.py                       # prompt for username, port 9999\n"
            "  python main.py -u Alice              # set username, port 9999\n"
            "  python main.py -u Bob -p 9998        # second instance on same machine\n"
        ),
    )
    parser.add_argument("-u", "--username", type=str, default="",
                        help="Your display name (will be prompted if omitted)")
    parser.add_argument("-p", "--port", type=int, default=9999,
                        help="TCP port to listen on (default: 9999)")
    args = parser.parse_args()

    username = sanitize_username(args.username)
    if not username:
        username = prompt_username()

    app = ChatApp(username=username, port=args.port)
    try:
        asyncio.run(app.run())
    except (KeyboardInterrupt, SystemExit):
        print("\n\033[96mGoodbye!\033[0m")
    except Exception as exc:
        diagnostics.exc_trace(Src.STARTUP, "top-level asyncio.run()", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()