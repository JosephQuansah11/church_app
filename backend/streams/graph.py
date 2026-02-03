from aiostream import stream, pipe
from backend.streams.sources import AudioSource
from backend.streams.flows import ProcessingFlows

class TranslationGraph:
    """
    Akka Streams Graph DSL equivalent in Python
    Creates a bidirectional translation bridge (User A <-> User B)
    """
    
    def __init__(self, config_a_to_b: dict, config_b_to_a: dict):
        self.source_a = AudioSource(user_id="user_a")
        self.source_b = AudioSource(user_id="user_b")
        self.flows = ProcessingFlows()
        self.config_a_to_b = config_a_to_b  # {source_lang, target_lang}
        self.config_b_to_a = config_b_to_a
        
    async def bidirectional_stream(self):
        """
        Graph: 
        Source A → STT → Translate → TTS → Sink B
        Source B → STT → Translate → TTS → Sink A
        
        Uses aiostream.merge for multiplexing
        """
        # Pipeline A → B (English to Spanish example)
        pipe_a_to_b = (
            self.source_a.capture_stream("user_a")
            | self.flows.stt_flow(max_parallel=4)
            | self.flows.translation_flow(
                target_lang=self.config_a_to_b["target"], 
                max_parallel=3
            )
            | self.flows.tts_flow(max_parallel=2)
        )
        
        # Pipeline B → A (Spanish to English example)
        pipe_b_to_a = (
            self.source_b.capture_stream("user_b")
            | self.flows.stt_flow(max_parallel=4)
            | self.flows.translation_flow(
                target_lang=self.config_b_to_a["target"], 
                max_parallel=3
            )
            | self.flows.tts_flow(max_parallel=2)
        )
        
        # Merge both streams (broadcast to respective sinks)
        # In production, these would route to WebSocket/WebRTC sinks
        merged = stream.merge(pipe_a_to_b, pipe_b_to_a)
        
        async with merged.stream() as streamer:
            async for audio_chunk in streamer:
                yield audio_chunk  # Route to appropriate audio output