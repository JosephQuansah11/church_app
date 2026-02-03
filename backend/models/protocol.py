from dataclasses import dataclass
from typing import Optional, Literal
import numpy as np
import time

@dataclass
class AudioChunk:
    """Immutable audio packet flowing through the stream"""
    pcm_data: np.ndarray          # 16-bit PCM @ 16kHz
    timestamp: float              # Origin timestamp
    sample_rate: int = 16000
    channel: Literal["user_a", "user_b"] = "user_a"
    
    @property
    def latency_ms(self) -> float:
        return (time.time() - self.timestamp) * 1000

@dataclass
class Transcription:
    text: str
    confidence: float
    language: str
    original_chunk: AudioChunk

@dataclass
class Translation:
    translated_text: str
    target_language: str
    source_transcription: Transcription
    processing_time_ms: float