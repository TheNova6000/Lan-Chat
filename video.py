"""
video.py — Video call functionality using OpenCV  (fixed)
=========================================================
Fixes vs original
-----------------
1. asyncio.create_task() IN SYNC METHODS  — The original called
   asyncio.create_task() from start_call(), stop_call(), and _answer_call(),
   all of which are synchronous.  create_task() requires a running event loop
   in the current thread and crashes with "no running event loop" when called
   from a regular method.

   Fix: all coroutines that need to send messages now use
   asyncio.run_coroutine_threadsafe(coro, self._loop) which is explicitly
   designed for calling async code from non-async / threaded contexts.
   self._loop is captured from the event loop at construction time.

2. _video_loop() GOT EVENT LOOP WRONG  — asyncio.get_event_loop() inside a
   thread started AFTER the event loop is running returns a NEW event loop,
   not the main one.  Fixed: store the loop at __init__ time (in the main
   thread) and pass it through.

3. _answer_call() RECURSION BUG  — it called self.start_call() which would
   re-send MSG_VIDEO_OFFER to the peer who just offered to us, starting an
   infinite offer loop.  Fixed: _accept_incoming() now only opens the webcam
   and starts the sending thread without sending any offer.

4. DOUBLE CLEANUP  — _video_loop called self._cleanup() at the end AND
   stop_call() also called it, leading to double cv2.destroyWindow() which
   can raise on some platforms.  Fixed with a _cleaned_up guard flag.
"""

import asyncio
import base64
import threading
import time
from typing import Dict, Optional, Callable

import cv2
import numpy as np

from protocol import (
    MSG_VIDEO_OFFER, MSG_VIDEO_FRAME, MSG_VIDEO_ANSWER, MSG_VIDEO_HANGUP,
)


class VideoCall:
    """Manages one video call with one peer."""

    def __init__(
        self,
        peer_username: str,
        peer_manager,
        local_username: str,
        on_frame_received: Optional[Callable[[str, np.ndarray], None]] = None,
        on_call_ended: Optional[Callable[[str], None]] = None,
    ):
        self.peer_username     = peer_username
        self.peer_manager      = peer_manager
        self.local_username    = local_username
        self.on_frame_received = on_frame_received
        self.on_call_ended     = on_call_ended

        # Video settings
        self.width        = 320
        self.height       = 240
        self.fps          = 15
        self.jpeg_quality = 80

        # State flags
        self.running     = False   # video thread is running
        self.call_active = False   # handshake complete, frames flowing
        self._cleaned_up = False   # guard against double cleanup

        # Threading
        self.stop_event   = threading.Event()
        self.video_thread: Optional[threading.Thread] = None

        # OpenCV capture
        self.cap: Optional[cv2.VideoCapture] = None

        # Window names
        self._out_win = f"You ({local_username})"
        self._in_win  = f"Peer ({peer_username})"

        # Capture the event loop NOW, while we are in the main thread.
        # This is the loop we will use for all run_coroutine_threadsafe calls.
        try:
            self._loop = asyncio.get_event_loop()
        except RuntimeError:
            self._loop = asyncio.new_event_loop()

    # -------------------------------------------------------------------------
    # Public API
    # -------------------------------------------------------------------------

    def start_call(self) -> bool:
        """
        Initiator side: open webcam, send MSG_VIDEO_OFFER, start sending frames.
        Returns False if the webcam cannot be opened.
        """
        if self.running:
            return False

        if not self._open_webcam():
            return False

        # Send the offer (fire-and-forget via the event loop)
        self._schedule(self._send_offer())

        self.running = True
        self.stop_event.clear()
        self.video_thread = threading.Thread(target=self._video_loop, daemon=True)
        self.video_thread.start()

        print(f"[VIDEO] Calling {self.peer_username} ...")
        return True

    def stop_call(self) -> None:
        """End the call from our side: send hangup, stop thread, release webcam."""
        if not self.running:
            return

        self.running     = False
        self.call_active = False
        self.stop_event.set()

        # Send hangup to peer
        peer = self.peer_manager.get_peer_by_username(self.peer_username)
        if peer:
            self._schedule(self.peer_manager.send_to(
                peer.peer_id,
                {"type": MSG_VIDEO_HANGUP, "username": self.local_username},
            ))

        if self.video_thread and self.video_thread.is_alive():
            self.video_thread.join(timeout=2.0)

        self._cleanup()

        if self.on_call_ended:
            self.on_call_ended(self.peer_username)

        print(f"[VIDEO] Call with {self.peer_username} ended.")

    def handle_incoming_message(self, msg: dict) -> None:
        """
        Dispatch an incoming video protocol message.
        Called from the asyncio read loop (main thread / event loop thread).
        """
        mtype    = msg.get("type")
        username = msg.get("username", "unknown")

        if mtype == MSG_VIDEO_OFFER:
            print(f"[VIDEO] Incoming call from {username} — accepting ...")
            self._accept_incoming(msg)

        elif mtype == MSG_VIDEO_ANSWER:
            if msg.get("accepted", False):
                print(f"[VIDEO] {username} accepted the call.")
                self.call_active = True
            else:
                print(f"[VIDEO] {username} rejected the call.")
                self.stop_call()

        elif mtype == MSG_VIDEO_FRAME:
            if not self.call_active:
                self.call_active = True
            self._display_incoming_frame(msg)

        elif mtype == MSG_VIDEO_HANGUP:
            print(f"[VIDEO] {username} ended the call.")
            # Don't call stop_call() here — we're already being torn down
            # by _handle_video_hangup in main.py; just clean up locally.
            self.running     = False
            self.call_active = False
            self.stop_event.set()
            self._cleanup()
            if self.on_call_ended:
                self.on_call_ended(self.peer_username)

    # -------------------------------------------------------------------------
    # Internal helpers
    # -------------------------------------------------------------------------

    def _open_webcam(self) -> bool:
        """Try to open webcam index 0. Returns False on failure."""
        self.cap = cv2.VideoCapture(0)
        if not self.cap.isOpened():
            print(f"[VIDEO] Could not open webcam.")
            self.cap = None
            return False
        self.cap.set(cv2.CAP_PROP_FRAME_WIDTH,  self.width)
        self.cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self.height)
        self.cap.set(cv2.CAP_PROP_FPS,          self.fps)
        return True

    def _accept_incoming(self, offer_msg: dict) -> None:
        """
        Answerer side: send MSG_VIDEO_ANSWER (accepted=True), open webcam,
        start sending frames.

        NOTE: does NOT call start_call() to avoid re-sending MSG_VIDEO_OFFER.
        """
        offerer_username = offer_msg.get("username", "")
        peer = self.peer_manager.get_peer_by_username(offerer_username)
        if peer:
            self._schedule(self.peer_manager.send_to(
                peer.peer_id,
                {
                    "type":     MSG_VIDEO_ANSWER,
                    "username": self.local_username,
                    "accepted": True,
                },
            ))

        # Open webcam and start sending (best-effort; ignore if already running)
        if not self.running:
            if self._open_webcam():
                self.call_active = True
                self.running     = True
                self.stop_event.clear()
                self.video_thread = threading.Thread(
                    target=self._video_loop, daemon=True
                )
                self.video_thread.start()

    def _send_offer(self):
        """Coroutine: send MSG_VIDEO_OFFER to the peer."""
        peer = self.peer_manager.get_peer_by_username(self.peer_username)
        if peer:
            return self.peer_manager.send_to(
                peer.peer_id,
                {
                    "type":     MSG_VIDEO_OFFER,
                    "username": self.local_username,
                    "width":    self.width,
                    "height":   self.height,
                    "fps":      self.fps,
                },
            )
        # Return a no-op coroutine if peer not found
        async def _noop():
            pass
        return _noop()

    def _schedule(self, coro) -> None:
        """
        Schedule a coroutine on the main event loop from any thread.
        Safe to call from __init__, sync methods, and threads.
        """
        asyncio.run_coroutine_threadsafe(coro, self._loop)

    # -------------------------------------------------------------------------
    # Video send loop (runs in a background thread)
    # -------------------------------------------------------------------------

    def _video_loop(self) -> None:
        """
        Capture frames from the webcam, encode as JPEG, send to peer.
        Runs in a daemon thread.  Uses run_coroutine_threadsafe for all
        async sends so the event loop is never blocked.
        """
        frame_interval  = 1.0 / self.fps
        last_frame_time = time.time()

        cv2.namedWindow(self._out_win, cv2.WINDOW_AUTOSIZE)

        while not self.stop_event.is_set() and self.running:
            now = time.time()

            if now - last_frame_time >= frame_interval:
                if self.cap and self.cap.isOpened():
                    ret, frame = self.cap.read()
                    if ret:
                        frame = cv2.resize(frame, (self.width, self.height))

                        # Encode JPEG
                        ok, buf = cv2.imencode(
                            ".jpg", frame,
                            [int(cv2.IMWRITE_JPEG_QUALITY), self.jpeg_quality],
                        )
                        if ok:
                            jpg_b64 = base64.b64encode(buf).decode("ascii")
                            peer = self.peer_manager.get_peer_by_username(self.peer_username)
                            if peer:
                                self._schedule(self.peer_manager.send_to(
                                    peer.peer_id,
                                    {
                                        "type":      MSG_VIDEO_FRAME,
                                        "username":  self.local_username,
                                        "data":      jpg_b64,
                                        "timestamp": now,
                                    },
                                ))

                        # Show our own video
                        cv2.imshow(self._out_win, frame)
                        last_frame_time = now
                    else:
                        print("[VIDEO] Webcam read failed — stopping.")
                        break
                else:
                    break

            # 'q' in either window ends the call
            key = cv2.waitKey(1) & 0xFF
            if key == ord("q"):
                self.stop_call()
                break

            time.sleep(0.005)

        self._cleanup()

    # -------------------------------------------------------------------------
    # Incoming frame display
    # -------------------------------------------------------------------------

    def _display_incoming_frame(self, msg: dict) -> None:
        """Decode and show a frame received from the peer."""
        b64 = msg.get("data", "")
        if not b64:
            return
        try:
            buf   = base64.b64decode(b64.encode("ascii"))
            arr   = np.frombuffer(buf, np.uint8)
            frame = cv2.imdecode(arr, cv2.IMREAD_COLOR)
            if frame is not None:
                frame = cv2.resize(frame, (self.width, self.height))
                cv2.imshow(self._in_win, frame)
                if self.on_frame_received:
                    self.on_frame_received(self.peer_username, frame)
        except Exception as e:
            print(f"[VIDEO] Frame decode error: {e}")

    # -------------------------------------------------------------------------
    # Cleanup
    # -------------------------------------------------------------------------

    def _cleanup(self) -> None:
        """Release webcam and destroy OpenCV windows. Safe to call once."""
        if self._cleaned_up:
            return
        self._cleaned_up = True

        if self.cap:
            self.cap.release()
            self.cap = None

        try:
            cv2.destroyWindow(self._out_win)
        except Exception:
            pass
        try:
            cv2.destroyWindow(self._in_win)
        except Exception:
            pass


# ── Global registry helpers (used by main.py) ─────────────────────────────────

_active_calls: Dict[str, VideoCall] = {}


def get_video_call(
    peer_username: str,
    peer_manager,
    local_username: str,
    on_frame_received: Optional[Callable] = None,
    on_call_ended: Optional[Callable] = None,
) -> VideoCall:
    """Get or create a VideoCall for peer_username."""
    if peer_username not in _active_calls:
        _active_calls[peer_username] = VideoCall(
            peer_username, peer_manager, local_username,
            on_frame_received, on_call_ended,
        )
    return _active_calls[peer_username]


def end_video_call(peer_username: str) -> None:
    """End and remove the call for this peer."""
    vc = _active_calls.pop(peer_username, None)
    if vc:
        vc.stop_call()


def end_all_video_calls() -> None:
    """End every active video call."""
    for peer_username in list(_active_calls.keys()):
        end_video_call(peer_username)