"""
server.py — Deploy on Render (Free tier works!)
WebSocket relay: receives frames from streamer, broadcasts to viewers.

Install:
    pip install websockets

Environment variables to set on Render:
    STREAM_PASSWORD=your_password_here   (default: stream123)
    PORT=10000                           (Render sets this automatically)

Deploy steps:
    1. Push this file + requirements.txt to a GitHub repo
    2. Create a new "Web Service" on render.com
    3. Set Build Command: pip install -r requirements.txt
    4. Set Start Command: python server.py
    5. Add environment variable STREAM_PASSWORD
"""

import asyncio
import json
import os
import time
import websockets
from websockets.server import serve

# ─── Config ───────────────────────────────────────────────────────────────────
PASSWORD    = os.environ.get("STREAM_PASSWORD", "stream123")
PORT        = int(os.environ.get("PORT", 10000))
MAX_VIEWERS = 20
# ──────────────────────────────────────────────────────────────────────────────

# State
streamers: set = set()   # WebSocket connections from streamers
viewers:   set = set()   # WebSocket connections from viewers
last_frame: dict | None = None
stats = {
    "frames_relayed": 0,
    "start_time": time.time(),
    "streamer_connected": False,
}


async def broadcast_to_viewers(message: str):
    """Send a message to all connected viewers."""
    if not viewers:
        return
    # Send to all viewers concurrently, ignore disconnected ones
    results = await asyncio.gather(
        *[v.send(message) for v in viewers],
        return_exceptions=True
    )
    # Remove viewers that errored
    dead = {v for v, r in zip(list(viewers), results) if isinstance(r, Exception)}
    viewers.difference_update(dead)


async def handle_connection(websocket):
    """Handle a new WebSocket connection (could be streamer or viewer)."""
    remote = websocket.remote_address
    print(f"🔌 New connection from {remote}")
    
    try:
        # First message must be auth
        raw = await asyncio.wait_for(websocket.recv(), timeout=10)
        msg = json.loads(raw)
        
        if msg.get("type") != "auth":
            await websocket.send(json.dumps({"type": "error", "message": "First message must be auth"}))
            return
        
        role = msg.get("role")
        
        # ── STREAMER ──────────────────────────────────────────────────────────
        if role == "streamer":
            if msg.get("password") != PASSWORD:
                await websocket.send(json.dumps({"type": "error", "message": "Wrong password"}))
                print(f"❌ Streamer auth failed from {remote}")
                return
            
            streamers.add(websocket)
            stats["streamer_connected"] = True
            print(f"✅ Streamer connected from {remote} | Total viewers: {len(viewers)}")
            
            await websocket.send(json.dumps({"type": "auth_ok", "role": "streamer"}))
            
            # Notify viewers that streamer is live
            await broadcast_to_viewers(json.dumps({"type": "streamer_connected"}))
            
            try:
                async for raw_frame in websocket:
                    frame_msg = json.loads(raw_frame)
                    
                    if frame_msg.get("type") == "frame":
                        # Cache latest frame for new viewers joining
                        last_frame_json = raw_frame
                        globals()["last_frame"] = last_frame_json
                        
                        # Relay to all viewers
                        await broadcast_to_viewers(raw_frame)
                        stats["frames_relayed"] += 1
                        
            finally:
                streamers.discard(websocket)
                stats["streamer_connected"] = False
                print(f"📴 Streamer disconnected from {remote}")
                await broadcast_to_viewers(json.dumps({"type": "streamer_disconnected"}))
        
        # ── VIEWER ────────────────────────────────────────────────────────────
        elif role == "viewer":
            if len(viewers) >= MAX_VIEWERS:
                await websocket.send(json.dumps({"type": "error", "message": "Max viewers reached"}))
                return
            
            viewers.add(websocket)
            viewer_count = len(viewers)
            print(f"👁️  Viewer connected from {remote} | Total viewers: {viewer_count}")
            
            # Send welcome + current status
            await websocket.send(json.dumps({
                "type": "auth_ok",
                "role": "viewer",
                "streamer_online": len(streamers) > 0,
                "viewer_count": viewer_count
            }))
            
            # Send last frame immediately so viewer doesn't wait
            if last_frame and len(streamers) > 0:
                await websocket.send(last_frame)
            
            try:
                # Keep connection alive, handle pings
                async for _ in websocket:
                    pass  # Viewers don't send data (except pings handled by library)
            finally:
                viewers.discard(websocket)
                print(f"👁️  Viewer disconnected from {remote} | Remaining: {len(viewers)}")
        
        else:
            await websocket.send(json.dumps({"type": "error", "message": f"Unknown role: {role}"}))
    
    except asyncio.TimeoutError:
        print(f"⏱️  Auth timeout from {remote}")
    except json.JSONDecodeError:
        print(f"❌ Invalid JSON from {remote}")
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        print(f"⚠️  Error handling {remote}: {e}")


async def status_loop():
    """Print server status every 30 seconds."""
    while True:
        await asyncio.sleep(30)
        uptime = int(time.time() - stats["start_time"])
        print(f"📊 Status | Uptime: {uptime}s | Streamers: {len(streamers)} | "
              f"Viewers: {len(viewers)} | Frames relayed: {stats['frames_relayed']}")


async def main():
    print(f"🚀 Screen Stream Relay Server")
    print(f"   Port     : {PORT}")
    print(f"   Password : {'*' * len(PASSWORD)}")
    print(f"   Max viewers: {MAX_VIEWERS}")
    print()
    
    asyncio.create_task(status_loop())
    
    async with serve(handle_connection, "0.0.0.0", PORT, max_size=10 * 1024 * 1024):
        print(f"✅ Server listening on ws://0.0.0.0:{PORT}")
        print(f"   Waiting for streamer and viewers...\n")
        await asyncio.Future()  # Run forever


if __name__ == "__main__":
    asyncio.run(main())
