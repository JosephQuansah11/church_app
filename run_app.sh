# 1. Install dependencies
pip install fastapi uvicorn websockets aiostream numpy sounddevice torch torchaudio faster-whisper argostranslate piper-tts python-opuslib grpcio

# 2. Download VAD model (first run)
python -c "import torch; torch.hub.load('snakers4/silero-vad', 'silero_vad')"

# 3. Start server
python -m backend.main

# 4. Test with web client or mobile app