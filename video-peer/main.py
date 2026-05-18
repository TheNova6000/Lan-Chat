#!/usr/bin/env python3
"""
main.py — ASCII Video Call over LAN
Entry point for the video peer application.
"""

import asyncio
import argparse
import sys
import os

# Add current directory to path so we can import our modules
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from video_engine import VideoEngine
from peer_manager import VideoPeerManager
from display import VideoDisplay
from utils import get_local_ip

async def main():
    parser = argparse.ArgumentParser(
        description="ASCII Video Call — P2P over LAN",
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
                        help="UDP port to listen on (default: 9999)")
    args = parser.parse_args()

    # Get or prompt for username
    username = args.username.strip()
    if not username:
        username = input("Enter your username: ").strip()
        while not username:
            username = input("Username cannot be empty. Enter your username: ").strip()

    port = args.port
    local_ip = get_local_ip()

    print(f"\nStarting ASCII Video Call for {username} at {local_ip}:{port}")
    print("This is a simulated ASCII video call for demonstration purposes.")
    print("Press Ctrl+C to exit.\n")

    # Initialize components
    video_engine = VideoEngine()
    display = VideoDisplay(username)
    
    # Pass display callback to peer manager so it can send received frames to display
    peer_manager = VideoPeerManager(username, port, display_callback=display.queue_frame)

    try:
        # Create tasks
        video_task = asyncio.create_task(_video_loop(video_engine, peer_manager))
        peer_task = asyncio.create_task(peer_manager.start())
        display_task = asyncio.create_task(display.start())

        # Wait for all tasks
        await asyncio.gather(video_task, peer_task, display_task)
        
    except KeyboardInterrupt:
        print("\nShutting down video call...")
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)

async def _video_loop(video_engine: VideoEngine, peer_manager: VideoPeerManager):
    """Loop that generates frames and sends them to peers."""
    frame_id = 0
    async for frame in video_engine.start():  # This is an async generator
        frame_id += 1
        # Queue frame for transmission
        peer_manager.queue_frame(frame, frame_id)
        # Small delay to prevent overwhelming the queue
        await asyncio.sleep(0.01)

if __name__ == "__main__":
    asyncio.run(main())