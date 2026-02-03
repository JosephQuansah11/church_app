import asyncio
import numpy as np
import sounddevice as sd
from aiostream import pipe, stream
from backend.models.protocol import AudioChunk

class AudioSource:
    """Akka-style Source for microphone input with backpressure control"""
    
    def __init__(self, sample_rate=16000, chunk_duration_ms=100):
        self.sample_rate = sample_rate
        self.chunk_size = int(sample_rate * (chunk_duration_ms / 1000))
        self.queue = asyncio.Queue(maxsize=10)  # Backpressure buffer
        
    async def capture_stream(self, user_id: str):
        """Generates infinite stream of AudioChunk"""
        def callback(indata, frames, time_info, status):
            try:
                self.queue.put_nowait(indata.copy())
            except asyncio.QueueFull:
                pass  # Drop frame if backpressure exceeded (real-time constraint)
        
        with sd.InputStream(
            samplerate=self.sample_rate,
            channels=1,
            dtype=np.int16,
            blocksize=self.chunk_size,
            callback=callback
        ):
            while True:
                data = await self.queue.get()
                yield AudioChunk(
                    pcm_data=data.flatten(),
                    timestamp=asyncio.get_event_loop().time(),
                    channel=user_id
                )