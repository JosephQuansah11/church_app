# mobile/main.py
from kivy.app import App
from kivy.uix.boxlayout import BoxLayout
import asyncio
import websockets
import numpy as np
import sounddevice as sd
import opuslib

class EchoBridgeClient:
    """
    Mobile client using WebSocket for transport
    Optimized for cellular networks (Opus codec compression)
    """
    
    def __init__(self, server_url, session_id, role):
        self.url = f"{server_url}/ws/{session_id}/{role}"
        self.opus_encoder = opuslib.Encoder(16000, 1, opuslib.APPLICATION_VOIP)
        self.opus_decoder = opuslib.Decoder(16000, 1)
        self.ws = None
        
    async def start(self):
        self.ws = await websockets.connect(self.url)
        
        # Parallel tasks: Upload (mic) and Download (speaker)
        await asyncio.gather(
            self._upload_stream(),
            self._download_stream()
        )
    
    async def _upload_stream(self):
        """Capture mic → Encode Opus → WebSocket"""
        def callback(indata, frames, time_info, status):
            # Encode to Opus (compressed for mobile bandwidth)
            encoded = self.opus_encoder.encode(indata.tobytes(), frames)
            asyncio.create_task(self.ws.send(encoded))
        
        with sd.InputStream(
            samplerate=16000, 
            channels=1, 
            dtype=np.int16,
            blocksize=960,  # 60ms frames
            callback=callback
        ):
            while True:
                await asyncio.sleep(0.1)
    
    async def _download_stream(self):
        """WebSocket → Decode Opus → Speaker"""
        with sd.OutputStream(
            samplerate=16000, 
            channels=1, 
            dtype=np.int16,
            blocksize=960
        ) as out_stream:
            async for message in self.ws:
                # Decode Opus to PCM
                pcm = self.opus_decoder.decode(message, 960)
                out_stream.write(np.frombuffer(pcm, dtype=np.int16))

class EchoBridgeApp(App):
    def build(self):
        # Kivy UI implementation...
        pass

if __name__ == "__main__":
    # Android service entry point
    EchoBridgeApp().run()