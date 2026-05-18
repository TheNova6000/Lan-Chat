"""
video_engine.py — ASCII video frame generation
Generates simulated ASCII video frames for transmission.
"""

import asyncio
import random
import time
from typing import AsyncGenerator

class VideoEngine:
    """Generates simulated ASCII video frames."""
    
    def __init__(self, width: int = 60, height: int = 20):
        self.width = width
        self.height = height
        self.frame_count = 0
        self.running = False
        
        # ASCII characters for different intensities
        self.chars = " .:-=+*#%@"
        
    def _generate_frame(self) -> str:
        """Generate a single ASCII frame with moving patterns."""
        self.frame_count += 1
        t = self.frame_count * 0.1  # Time variable for animation
        
        frame_lines = []
        for y in range(self.height):
            line = []
            for x in range(self.width):
                # Create interesting patterns using sine waves
                value = (
                    0.3 * ((x * 0.1 + t) % 1) +
                    0.3 * ((y * 0.1 + t * 0.5) % 1) +
                    0.4 * ((x * 0.05 + y * 0.05 + t * 0.3) % 1)
                )
                
                # Add some random noise for texture
                value += random.uniform(-0.1, 0.1)
                value = max(0, min(1, value))
                
                # Map to ASCII character
                char_index = int(value * (len(self.chars) - 1))
                line.append(self.chars[char_index])
            
            frame_lines.append(''.join(line))
        
        # Add header with frame counter
        header = f"FRAME {self.frame_count:04d} | ASCII VIDEO CALL"
        header = header.ljust(self.width)[:self.width]
        
        return header + '\n' + '\n'.join(frame_lines)
    
    async def frame_generator(self) -> AsyncGenerator[str, None]:
        """Async generator that yields frames continuously."""
        self.running = True
        while self.running:
            yield self._generate_frame()
            # Aim for ~10 FPS (adjustable)
            await asyncio.sleep(0.1)
    
    async def start(self):
        """Start the video engine and return frame generator."""
        self.running = True
        async for frame in self.frame_generator():
            yield frame
    
    def stop(self):
        """Stop the video engine."""
        self.running = False