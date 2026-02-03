"""
Voice Activity Detection for intelligent audio segmentation
Uses Silero VAD or WebRTC VAD to detect speech boundaries
"""
import numpy as np
import asyncio
import torch
import torchaudio
from typing import AsyncIterator, Optional, Callable
from backend.models.protocol import AudioChunk
import logging

logger = logging.getLogger(__name__)

class VADProcessor:
    """
    Voice Activity Detection processor
    Segments continuous audio into speech chunks for translation
    Reduces processing load by filtering silence
    """
    
    def __init__(self, 
                 aggressiveness: int = 2,
                 min_speech_duration_ms: int = 250,
                 max_silence_duration_ms: int = 500):
        self.aggressiveness = aggressiveness
        self.min_speech_duration = min_speech_duration_ms / 1000
        self.max_silence_duration = max_silence_duration_ms / 1000
        self.sample_rate = 16000
        
        # Load Silero VAD (accurate) or use WebRTC VAD (lightweight)
        self.model, utils = torch.hub.load(
            repo_or_dir='snakers4/silero-vad',
            model='silero_vad',
            force_reload=False,
            onnx=False
        )
        self.get_speech_timestamps = utils[0]
        
        # State for streaming VAD
        self.buffer = np.array([], dtype=np.int16)
        self.speech_start = None
        self.silence_duration = 0
        
    async def process_stream(self, 
                           source: AsyncIterator[AudioChunk],
                           on_speech_start: Optional[Callable] = None,
                           on_speech_end: Optional[Callable] = None) -> AsyncIterator[AudioChunk]:
        """
        Reactive flow: Input AudioChunk → Output segmented speech chunks
        Buffers audio until speech end detected, then yields complete utterance
        """
        async for chunk in source:
            self.buffer = np.concatenate([self.buffer, chunk.pcm_data])
            
            # Process in 30ms windows (VAD requirement)
            window_samples = int(0.03 * self.sample_rate)
            
            if len(self.buffer) >= window_samples:
                # Run VAD on buffer
                speech_prob = await self._get_speech_prob(self.buffer)
                
                is_speech = speech_prob > 0.5
                
                if is_speech:
                    if self.speech_start is None:
                        self.speech_start = chunk.timestamp
                        if on_speech_start:
                            await on_speech_start()
                    self.silence_duration = 0
                else:
                    if self.speech_start is not None:
                        self.silence_duration += 0.03  # 30ms window
                        
                        if self.silence_duration >= self.max_silence_duration:
                            # Speech segment ended
                            duration = chunk.timestamp - self.speech_start
                            if duration >= self.min_speech_duration:
                                # Yield complete utterance
                                utterance = AudioChunk(
                                    pcm_data=self.buffer.copy(),
                                    timestamp=self.speech_start,
                                    sample_rate=self.sample_rate,
                                    channel=chunk.channel
                                )
                                if on_speech_end:
                                    await on_speech_end(utterance)
                                yield utterance
                            
                            # Reset buffer
                            self.buffer = np.array([], dtype=np.int16)
                            self.speech_start = None
                            self.silence_duration = 0
            
            # Prevent buffer overflow during long silence
            if len(self.buffer) > self.sample_rate * 5:  # Max 5 seconds
                self.buffer = self.buffer[-window_samples:]
    
    async def _get_speech_prob(self, audio: np.ndarray) -> float:
        """Run VAD model on audio buffer"""
        # Convert to float32 tensor [-1, 1]
        tensor = torch.from_numpy(audio.astype(np.float32) / 32768.0)
        
        # Run in thread pool to not block asyncio
        loop = asyncio.get_event_loop()
        prob = await loop.run_in_executor(
            None,
            lambda: self.model(tensor, self.sample_rate).item()
        )
        return prob
    
    def reset(self):
        """Reset state for new conversation"""
        self.buffer = np.array([], dtype=np.int16)
        self.speech_start = None
        self.silence_duration = 0

class SmartSegmentationFlow:
    """
    Akka Streams-style flow for VAD-based segmentation
    Splits stream into meaningful utterances for translation
    """
    
    def __init__(self):
        self.vad = VADProcessor()
    
    def segment_flow(self):
        """
        Flow: Continuous AudioChunk → Segmented Utterances
        Groups audio by speech boundaries
        """
        async def segment(source):
            buffer = []
            async for utterance in self.vad.process_stream(source):
                yield utterance
        
        return segment
    
    def buffering_flow(self, max_buffer_ms: int = 1000):
        """
        Alternative: Simple time-based buffering for low-latency mode
        Sacrifices accuracy for speed (translates every N ms regardless)
        """
        buffer = []
        buffer_samples = int(16000 * (max_buffer_ms / 1000))
        
        async def buffer_chunks(source):
            nonlocal buffer
            async for chunk in source:
                buffer.extend(chunk.pcm_data)
                
                if len(buffer) >= buffer_samples:
                    yield AudioChunk(
                        pcm_data=np.array(buffer[:buffer_samples], dtype=np.int16),
                        timestamp=chunk.timestamp,
                        sample_rate=chunk.sample_rate,
                        channel=chunk.channel
                    )
                    buffer = buffer[buffer_samples:]
        
        return buffer_chunks