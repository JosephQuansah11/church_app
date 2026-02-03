from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
import asyncio
import numpy as np
from backend.streams.graph import TranslationGraph

app = FastAPI(title="EchoBridge RT Translator")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class TranslationSession:
    """Manages bidirectional stream for a pair of mobile clients"""
    
    def __init__(self, session_id: str, lang_pair: tuple):
        self.session_id = session_id
        self.lang_a, self.lang_b = lang_pair
        self.graph = TranslationGraph(
            config_a_to_b={"target": self.lang_b},
            config_b_to_a={"target": self.lang_a}
        )
        self.connections = {}
        
    async def handle_client(self, websocket: WebSocket, user_role: str):
        await websocket.accept()
        self.connections[user_role] = websocket
        
        try:
            if user_role == "user_a":
                await self._process_upstream(websocket, "user_a")
            else:
                await self._process_upstream(websocket, "user_b")
                
            # Start the bidirectional graph if both connected
            if len(self.connections) == 2:
                asyncio.create_task(self._run_graph())
                
        except Exception as e:
            print(f"Client error: {e}")
        finally:
            del self.connections[user_role]
    
    async def _process_upstream(self, websocket: WebSocket, user: str):
        """Receive audio chunks from mobile, push to stream"""
        while True:
            message = await websocket.receive_bytes()
            # Decode Opus/PCM from mobile, push to AudioSource queue
            pcm = np.frombuffer(message, dtype=np.int16)
            # Inject into stream...
    
    async def _run_graph(self):
        """Execute the Akka-style stream graph"""
        async for audio_chunk in self.graph.bidirectional_stream():
            # Route to correct client
            target = "user_b" if audio_chunk.channel == "output_a" else "user_a"
            if target in self.connections:
                # Encode to Opus for mobile efficiency
                await self.connections[target].send_bytes(
                    audio_chunk.pcm_data.tobytes()
                )

sessions = {}

@app.websocket("/ws/{session_id}/{user_role}")
async def websocket_endpoint(websocket: WebSocket, session_id: str, user_role: str):
    if session_id not in sessions:
        # Create new translation session (e.g., en-es)
        sessions[session_id] = TranslationSession(session_id, ("en", "es"))
    
    await sessions[session_id].handle_client(websocket, user_role)