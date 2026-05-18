"""
display.py — Handles display of ASCII video frames
Manages the terminal output for received video frames.
"""

import asyncio
import os
import sys
from typing import Optional

class VideoDisplay:
    """Handles display of ASCII video frames in terminal."""
    
    def __init__(self, username: str):
        self.username = username
        self.running = False
        self.frame_queue: asyncio.Queue = asyncio.Queue(maxsize=5)  # Limit queue size
        self.latest_frame: Optional[str] = None
        self.frame_count = 0
        self.last_display_time = 0
        
        # Clear screen and hide cursor
        self._init_display()
    
    def _init_display(self):
        """Initialize the display."""
        # Clear screen
        os.system('cls' if os.name == 'nt' else 'clear')
        print(f"ASCII Video Call - {self.username}")
        print("=" * 50)
        print("Waiting for video frames...")
        print("=" * 50)
    
    async def start(self):
        """Start the display loop."""
        self.running = True
        display_task = asyncio.create_task(self._display_loop())
        
        try:
            await display_task
        except asyncio.CancelledError:
            pass
        finally:
            self._cleanup_display()
    
    async def _display_loop(self):
        """Main display loop - shows latest received frame."""
        while self.running:
            try:
                # Try to get a frame with timeout
                frame = await asyncio.wait_for(self.frame_queue.get(), timeout=0.1)
                self.latest_frame = frame
                self.frame_count += 1
                
                # Display the frame (throttle to avoid flicker)
                current_time = asyncio.get_event_loop().time()
                if current_time - self.last_display_time > 0.05:  # ~20 FPS max
                    self._display_frame(frame)
                    self.last_display_time = current_time
                    
            except asyncio.TimeoutError:
                # No new frame, display last one if available
                if self.latest_frame and (asyncio.get_event_loop().time() - self.last_display_time > 0.1):
                    self._display_frame(self.latest_frame)
                    self.last_display_time = asyncio.get_event_loop().time()
                continue
            except Exception as e:
                if self.running:
                    print(f"[DISPLAY] Error: {e}")
                await asyncio.sleep(0.1)
    
    def _display_frame(self, frame: str):
        """Display a frame in the terminal."""
        try:
            # Move cursor to home position and clear from there
            sys.stdout.write('\033[H\033[J')
            sys.stdout.flush()
            
            # Show username and frame counter
            print(f"ASCII Video Call - {self.username} | Frame: {self.frame_count}")
            print("=" * 50)
            
            # Show the frame
            print(frame, end='')
            sys.stdout.flush()
            
        except Exception as e:
            print(f"[DISPLAY] Failed to display frame: {e}")
    
    def _cleanup_display(self):
        """Clean up the display."""
        self.running = False
        # Show cursor and clear screen
        sys.stdout.write('\033[?25h\033[H\033[J')
        sys.stdout.flush()
        print("Video call ended.")
    
    def queue_frame(self, frame: str):
        """Queue a frame for display (non-blocking)."""
        if self.running:
            try:
                self.frame_queue.put_nowait(frame)
            except asyncio.QueueFull:
                # Drop frame if queue is full - better to show latest than buffer
                try:
                    self.frame_queue.get_nowait()  # Remove oldest
                    self.frame_queue.put_nowait(frame)  # Add newest
                except asyncio.QueueEmpty:
                    pass
    
    def stop(self):
        """Stop the display."""
        self.running = False