import asyncio
import numpy as np
from piper import PiperVoice
import io

class TTSEngine:
    """
    Piper TTS (local, fast) or Coqui TTS
    Streams audio chunks for immediate playback
    """
    
    def __init__(self, model_path="en_US-lessac-medium.onnx"):
        self.voice = PiperVoice.load(model_path)
        self._loop = asyncio.get_event_loop()
        
    async def synthesize_async(self, text: str, lang: str) -> np.ndarray:
        """
        Synthesize to PCM with minimal buffering
        """
        audio_buffer = io.BytesIO()
        
        await self._loop.run_in_executor(
            None,
            lambda: self.voice.synthesize(
                text,
                audio_buffer,
                speaker_id=None,
                length_scale=1.0,  # Speed up slightly for latency
                sentence_silence=0.0  # No padding
            )
        )
        
        # Convert WAV bytes to PCM numpy array
        audio_buffer.seek(0)
        # Parse WAV header and return raw PCM...
        return pcm_data