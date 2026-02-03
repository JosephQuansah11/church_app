#!/usr/bin/env python3
"""
EchoBridge Main Entry Point
Initializes FastAPI, WebSocket server, and Reactive Stream graphs
Author: Joseph Quansah Kotei
"""
import asyncio
import signal
import sys
from contextlib import asynccontextmanager
from typing import Dict

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

from backend.streams.graph import TranslationGraph
from backend.streams.sinks import AudioSinks
from backend.services.vad_processor import VADProcessor
from backend.transport.grpc_bridge import AkkaClusterBridge, HybridStreamGraph
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("EchoBridge")

# Global state
active_sessions: Dict[str, TranslationGraph] = {}
grpc_bridge: AkkaClusterBridge = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager
    Handles startup/shutdown of Akka connections and cleanup
    """
    # Startup
    logger.info("🚀 EchoBridge starting up...")
    
    # Try connecting to Akka cluster if configured
    global grpc_bridge
    try:
        grpc_bridge = AkkaClusterBridge(akka_host="localhost", port=8080)
        await grpc_bridge.connect()
        logger.info("✅ Connected to Akka Cluster")
    except Exception as e:
        logger.warning(f"⚠️  Akka Cluster unavailable, running in local mode: {e}")
        grpc_bridge = None
    
    yield
    
    # Shutdown
    logger.info("🛑 EchoBridge shutting down...")
    if grpc_bridge:
        await grpc_bridge.close()
    
    # Cleanup active sessions
    for session_id in list(active_sessions.keys()):
        del active_sessions[session_id]
        logger.info(f"Cleaned up session {session_id}")

# FastAPI App
app = FastAPI(
    title="EchoBridge RT Translator",
    description="Real-time bidirectional audio translation using Akka Streams semantics",
    version="0.1.0",
    lifespan=lifespan
)

# CORS for mobile clients
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class TranslationSession:
    """
    Manages bidirectional translation for a pair of users
    Implements the full reactive stream graph
    """
    
    def __init__(self, session_id: str, lang_a: str, lang_b: str):
        self.session_id = session_id
        self.lang_a = lang_a
        self.lang_b = lang_b
        self.connections = {}
        self.graph = None
        self.tasks = []
        
        # Initialize VAD for intelligent segmentation
        self.vad_a = VADProcessor()
        self.vad_b = VADProcessor()
        
    async def add_client(self, websocket: WebSocket, role: str):
        """Add WebSocket client to session"""
        await websocket.accept()
        self.connections[role] = websocket
        logger.info(f"Client {role} joined session {self.session_id}")
        
        # Start translation pipeline when both users connected
        if len(self.connections) == 2:
            await self._start_pipeline()
    
    async def _start_pipeline(self):
        """Initialize and start the bidirectional stream processing"""
        logger.info(f"Starting translation pipeline for session {self.session_id}")
        
        # Create translation graph
        self.graph = TranslationGraph(
            config_a_to_b={"source": self.lang_a, "target": self.lang_b},
            config_b_to_a={"source": self.lang_b, "target": self.lang_a}
        )
        
        # Start bidirectional processing tasks
        task_a = asyncio.create_task(
            self._process_direction("user_a", "user_b", self.vad_a)
        )
        task_b = asyncio.create_task(
            self._process_direction("user_b", "user_a", self.vad_b)
        )
        
        self.tasks = [task_a, task_b]
        
        # Monitor tasks
        asyncio.create_task(self._monitor_tasks())
    
    async def _process_direction(self, from_role: str, to_role: str, vad: VADProcessor):
        """
        Process one direction: Source → VAD → STT → Translate → TTS → Sink
        """
        source_ws = self.connections[from_role]
        sink_ws = self.connections[to_role]
        
        try:
            # Create source stream from WebSocket
            async def websocket_source():
                while True:
                    try:
                        data = await source_ws.receive_bytes()
                        # Convert bytes to AudioChunk (assuming PCM 16-bit)
                        import numpy as np
                        pcm = np.frombuffer(data, dtype=np.int16)
                        from backend.models.protocol import AudioChunk
                        yield AudioChunk(
                            pcm_data=pcm,
                            timestamp=asyncio.get_event_loop().time(),
                            sample_rate=16000,
                            channel=from_role
                        )
                    except WebSocketDisconnect:
                        break
            
            # Build processing pipeline
            from backend.streams.flows import ProcessingFlows
            flows = ProcessingFlows()
            
            # Reactive stream composition
            source = websocket_source()
            
            # Add VAD segmentation
            segmented = vad.process_stream(source)
            
            # Add processing flows
            pipeline = (
                segmented
                | flows.stt_flow(max_parallel=2)
                | flows.translation_flow(
                    target_lang=self.lang_b if from_role == "user_a" else self.lang_a,
                    max_parallel=2
                )
                | flows.tts_flow(max_parallel=2)
            )
            
            # Consume to WebSocket sink
            async for audio_chunk in pipeline:
                try:
                    await sink_ws.send_bytes(audio_chunk.pcm_data.tobytes())
                except Exception as e:
                    logger.error(f"Failed to send to {to_role}: {e}")
                    break
                    
        except Exception as e:
            logger.error(f"Pipeline error {from_role}->{to_role}: {e}")
        finally:
            logger.info(f"Pipeline {from_role}->{to_role} ended")
    
    async def _monitor_tasks(self):
        """Monitor and restart tasks if they fail"""
        while self.tasks:
            done, pending = await asyncio.wait(
                self.tasks, 
                return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                if task.exception():
                    logger.error(f"Task failed: {task.exception()}")
            self.tasks = list(pending)
    
    async def remove_client(self, role: str):
        """Cleanup when client disconnects"""
        if role in self.connections:
            del self.connections[role]
        
        # Cancel tasks if one user leaves
        if len(self.connections) < 2:
            for task in self.tasks:
                task.cancel()
            self.tasks = []
        
        if not self.connections:
            # Remove session entirely
            if self.session_id in active_sessions:
                del active_sessions[self.session_id]

@app.get("/")
async def root():
    return {
        "service": "EchoBridge",
        "author": "Joseph Quansah Kotei",
        "status": "running",
        "active_sessions": len(active_sessions)
    }

@app.get("/health")
async def health():
    """Health check endpoint"""
    akka_healthy = False
    if grpc_bridge:
        akka_healthy = await grpc_bridge.health_check()
    
    return {
        "status": "healthy",
        "akka_cluster": "connected" if akka_healthy else "disconnected",
        "active_sessions": len(active_sessions)
    }

@app.websocket("/ws/translate/{session_id}/{role}")
async def translation_websocket(websocket: WebSocket, session_id: str, role: str):
    """
    WebSocket endpoint for mobile clients
    session_id: Unique conversation ID
    role: 'user_a' or 'user_b'
    """
    if session_id not in active_sessions:
        # Create new session with language pair (could be passed in query params)
        # Default: English <-> Spanish
        active_sessions[session_id] = TranslationSession(
            session_id=session_id,
            lang_a="en",
            lang_b="es"
        )
    
    session = active_sessions[session_id]
    
    try:
        await session.add_client(websocket, role)
        
        # Keep connection alive and handle incoming
        while True:
            # Data is handled in _process_direction tasks
            # This loop just keeps the connection open
            await asyncio.sleep(1)
            
    except WebSocketDisconnect:
        logger.info(f"Client {role} disconnected from session {session_id}")
        await session.remove_client(role)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        await session.remove_client(role)

def main():
    """Entry point for running the server"""
    uvicorn.run(
        "backend.main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,  # Disable in production
        workers=1     # Use 1 worker for WebSocket state (scale horizontally with multiple instances)
    )

if __name__ == "__main__":
    main()