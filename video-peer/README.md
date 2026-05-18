# ASCII Video Call — P2P over LAN

A terminal-based ASCII video call for devices on the same local WiFi network.
Transmits simulated ASCII video frames between peers using UDP for low latency.

## Features
- Simulated ASCII video feed (animated patterns)
- Peer-to-peer UDP transmission for real-time feel
- Simple text-based interface
- No external dependencies beyond Python 3.10+
- Automatic peer discovery on local network

## How It Works
1. Each peer generates ASCII art frames locally (simulating video)
2. Frames are compressed and sent via UDP to connected peers
3. Received frames are displayed in real-time in the terminal
4. Simple protocol for peer discovery and frame transmission

## Usage
```
python main.py -u YourName [-p 9999]  # Start with username
```

Then use `/connect <ip> <port>` to connect to another peer, or rely on auto-discovery.

## Limitations
- This is a simulated ASCII video call for demonstration
- Actual video capture would require external libraries (OpenCV, etc.)
- Frame rate is limited by terminal refresh and network speed
- Best experienced with simple ASCII patterns