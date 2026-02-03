"""
Akka Streams-style Sinks for audio output with backpressure handling
"""
import asyncio
import numpy as np
import sounddevice as sd
from typing import Callable, Optional
from aiostream import pipe
from backend.models.protocol import AudioChunk
import logging

logger = logging.getLogger(__name__)

class AudioSinks:
    """
    Collection of sink stages for the reactive stream
    Sinks consume the stream and perform side effects (audio playback/network send)
    """
    
    @staticmethod
    def local_playback_sink(
        sample_rate: int = 16000, 
        buffer_duration_ms: int = 200,
        on_underrun: Optional[Callable] = None
    ):
        """
        Sink that outputs to local speakers with circular buffer for jitter handling
        Uses asyncio.Queue with maxsize for backpressure (drops if too slow)
        """
        buffer_size = int(sample_rate * (buffer_duration_ms / 1000))
        queue = asyncio.Queue(maxsize=20)  # ~400ms buffer
        
        async def playback_task():
            """Background task consuming queue to sounddevice"""
            def callback(outdata, frames, time_info, status):
                if status:
                    logger.warning(f"Audio status: {status}")
                    if on_underrun:
                        on_underrun()
                
                try:
                    # Non-blocking get from queue
                    data = queue.get_nowait()
                    if len(data) < frames:
                        # Underrun - pad with zeros
                        outdata[:len(data)] = data.reshape(-1, 1)
                        outdata[len(data):] = 0
                    else:
                        outdata[:] = data[:frames].reshape(-1, 1)
                except asyncio.QueueEmpty:
                    outdata.fill(0)  # Silence on underrun
            
            with sd.OutputStream(
                samplerate=sample_rate,
                channels=1,
                dtype=np.int16,
                blocksize=buffer_size // 4,  # Smaller chunks for low latency
                callback=callback
            ):
                while True:
                    await asyncio.sleep(1)  # Keep stream alive
        
        async def consume(chunks):
            """Consume stream and push to queue"""
            # Start playback task
            playback_coro = asyncio.create_task(playback_task())
            
            try:
                async for chunk in chunks:
                    try:
                        # Drop oldest if full (prioritize real-time over completeness)
                        if queue.full():
                            try:
                                queue.get_nowait()
                                logger.debug("Sink backpressure: dropped frame")
                            except asyncio.QueueEmpty:
                                pass
                        
                        queue.put_nowait(chunk.pcm_data)
                    except Exception as e:
                        logger.error(f"Sink error: {e}")
                        
            finally:
                playback_coro.cancel()
                try:
                    await playback_coro
                except asyncio.CancelledError:
                    pass
        
        return consume
    
    @staticmethod
    def websocket_broadcast_sink(connections: dict, route_key: str):
        """
        Sink that broadcasts audio to WebSocket connections
        Implements selective routing based on translation direction
        """
        async def broadcast(chunks):
            async for chunk in chunks:
                # Determine target based on chunk metadata
                target_id = "user_b" if chunk.channel == "user_a" else "user_a"
                
                if target_id in connections:
                    ws = connections[target_id]
                    try:
                        # Send as binary PCM (or Opus encoded in production)
                        await ws.send_bytes(chunk.pcm_data.tobytes())
                    except Exception as e:
                        logger.error(f"WebSocket send failed: {e}")
                        # Remove dead connection
                        connections.pop(target_id, None)
        
        return broadcast
    
    @staticmethod
    def metrics_sink(stats_window: int = 100):
        """
        Sink that logs latency metrics every N chunks
        """
        latencies = []
        
        async def measure(chunks):
            nonlocal latencies
            async for chunk in chunks:
                latency = chunk.latency_ms
                latencies.append(latency)
                
                if len(latencies) >= stats_window:
                    avg_lat = sum(latencies) / len(latencies)
                    max_lat = max(latencies)
                    logger.info(f"Latency stats - Avg: {avg_lat:.1f}ms, Max: {max_lat:.1f}ms")
                    latencies = []
                
                yield chunk  # Pass-through for fan-out if needed
        
        return measure