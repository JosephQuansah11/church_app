import asyncio
from faster_whisper import WhisperModel
import numpy as np

class STTEngine:
    """
    Local STT for sub-100ms latency (no network roundtrip)
    Uses faster-whisper (CTranslate2) on GPU/CPU
    """
    
    def __init__(self, model_size="base"):
        # Load model once, reuse for all streams
        self.model = WhisperModel(
            model_size, 
            device="cuda" if self._has_cuda() else "cpu",
            compute_type="int8_float16"
        )
        self._loop = asyncio.get_event_loop()
        
    def _has_cuda(self):
        try:
            import torch
            return torch.cuda.is_available()
        except:
            return False
    
    async def transcribe_async(self, pcm_data: np.ndarray) -> tuple:
        """
        Async wrapper for CPU-intensive transcription
        Runs in thread pool to not block event loop
        """
        # Convert PCM to float32 [-1.0, 1.0]
        float_data = pcm_data.astype(np.float32) / 32768.0
        
        segments, info = await self._loop.run_in_executor(
            None,  # Default executor
            lambda: self.model.transcribe(
                float_data, 
                language=None,  # Auto-detect
                task="transcribe",
                vad_filter=True,  # Remove silence for speed
                condition_on_previous_text=False  # Reduce latency
            )
        )
        
        text = " ".join([seg.text for seg in segments])
        return text, 0.9, info.language