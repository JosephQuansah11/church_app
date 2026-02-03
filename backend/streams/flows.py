import asyncio
import time
from typing import AsyncIterable
from aiostream import pipe, stream
from backend.models.protocol import AudioChunk, Transcription, Translation
from backend.services.stt_engine import STTEngine
from backend.services.translation_engine import TranslationEngine
from backend.services.tts_engine import TTSEngine

class ProcessingFlows:
    """
    Akka Streams-style Flows with mapAsync for parallel processing
    """
    
    def __init__(self):
        self.stt = STTEngine()
        self.translator = TranslationEngine()
        self.tts = TTSEngine()
        
    def stt_flow(self, max_parallel: int = 4):
        """
        Flow: AudioChunk -> Transcription
        Uses mapAsyncUnordered for maximum throughput (latency > ordering)
        """
        async def transcribe(chunk: AudioChunk) -> Transcription:
            # Parallel async processing
            text, confidence, lang = await self.stt.transcribe_async(chunk.pcm_data)
            return Transcription(
                text=text,
                confidence=confidence,
                language=lang,
                original_chunk=chunk
            )
        
        return pipe.map(transcribe, ordered=False, task_limit=max_parallel)
    
    def translation_flow(self, target_lang: str, max_parallel: int = 3):
        """
        Flow: Transcription -> Translation
        """
        async def translate(trans: Transcription) -> Translation:
            start = time.time()
            translated = await self.translator.translate_async(
                trans.text, 
                source_lang=trans.language,
                target_lang=target_lang
            )
            return Translation(
                translated_text=translated,
                target_language=target_lang,
                source_transcription=trans,
                processing_time_ms=(time.time() - start) * 1000
            )
        
        return pipe.map(translate, ordered=False, task_limit=max_parallel)
    
    def tts_flow(self, max_parallel: int = 2):
        """
        Flow: Translation -> AudioChunk (synthesized)
        """
        async def synthesize(trans: Translation) -> AudioChunk:
            pcm_data = await self.tts.synthesize_async(
                trans.translated_text,
                lang=trans.target_language
            )
            return AudioChunk(
                pcm_data=pcm_data,
                timestamp=time.time(),  # New timestamp for output
                channel="output"
            )
        
        return pipe.map(synthesize, ordered=False, task_limit=max_parallel)