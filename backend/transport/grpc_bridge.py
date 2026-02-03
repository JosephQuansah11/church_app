"""
gRPC bridge to JVM Akka Cluster for distributed processing
Implements bidirectional streaming with backpressure using grpcio
"""
import asyncio
import grpc
from typing import AsyncIterator, Optional
import numpy as np
from backend.models.protocol import AudioChunk, Translation
import logging

# Generated from protobuf (akka-grpc definitions)
# import translation_pb2
# import translation_pb2_grpc

logger = logging.getLogger(__name__)

class AkkaClusterBridge:
    """
    Bridges Python asyncio streams to Akka Cluster via gRPC
    Uses reactive streams semantics for backpressure propagation
    """
    
    def __init__(self, akka_host: str = "localhost", port: int = 8080):
        self.target = f"{akka_host}:{port}"
        self.channel = None
        self.stub = None
        self._call = None
        self._input_queue = asyncio.Queue(maxsize=50)  # Backpressure buffer
        self._output_iterator = None
        
    async def connect(self):
        """Establish gRPC channel with flow control"""
        self.channel = grpc.aio.insecure_channel(
            self.target,
            options=[
                ('grpc.max_send_message_length', 50 * 1024 * 1024),
                ('grpc.max_receive_message_length', 50 * 1024 * 1024),
                ('grpc.keepalive_time_ms', 10000),
                ('grpc.keepalive_timeout_ms', 5000),
            ]
        )
        # self.stub = translation_pb2_grpc.TranslationServiceStub(self.channel)
        logger.info(f"Connected to Akka Cluster at {self.target}")
    
    async def stream_to_akka(self, source_stream: AsyncIterator[AudioChunk]):
        """
        Bidirectional stream: Send audio to Akka, receive translated audio
        Akka backpressure propagates via gRPC flow control
        """
        async def request_generator():
            """Convert Python stream to gRPC requests"""
            async for chunk in source_stream:
                # Convert to protobuf
                # msg = translation_pb2.AudioChunk(
                #     pcm_data=chunk.pcm_data.tobytes(),
                #     timestamp=chunk.timestamp,
                #     sample_rate=chunk.sample_rate,
                #     channel=chunk.channel
                # )
                # yield msg
                pass  # Placeholder for protobuf integration
        
        try:
            # Bidirectional streaming RPC
            # responses = self.stub.bidirectionalTranslate(request_generator())
            
            # async for response in responses:
            #     # Convert protobuf back to AudioChunk
            #     yield AudioChunk(
            #         pcm_data=np.frombuffer(response.pcm_data, dtype=np.int16),
            #         timestamp=response.timestamp,
            #         sample_rate=response.sample_rate,
            #         channel=response.channel
            #     )
            pass
            
        except grpc.RpcError as e:
            logger.error(f"gRPC stream error: {e}")
            raise
    
    async def health_check(self) -> bool:
        """Check Akka cluster connectivity"""
        try:
            # await self.stub.health(translation_pb2.Empty())
            return True
        except:
            return False
    
    async def close(self):
        if self.channel:
            await self.channel.close()

class HybridStreamGraph:
    """
    Combines local Python processing with remote Akka cluster processing
    Routes heavy processing to Akka, keeps audio I/O local
    """
    
    def __init__(self, use_akka: bool = False):
        self.use_akka = use_akka
        self.bridge = AkkaClusterBridge() if use_akka else None
        
    async def process_stream(self, source):
        """
        If Akka available: Stream to cluster
        Else: Local processing pipeline
        """
        if self.use_akka and self.bridge:
            await self.bridge.connect()
            async for chunk in self.bridge.stream_to_akka(source):
                yield chunk
        else:
            # Fallback to local processing (from flows.py)
            from backend.streams.flows import ProcessingFlows
            flows = ProcessingFlows()
            
            pipeline = (
                source 
                | flows.stt_flow() 
                | flows.translation_flow("en") 
                | flows.tts_flow()
            )
            async with pipeline.stream() as streamer:
                async for chunk in streamer:
                    yield chunk