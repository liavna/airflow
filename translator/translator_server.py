import asyncio
import os
import io
import wave
import tempfile
import traceback
import websockets
import time
import logging
import json
import httpx
import re
from collections import defaultdict

# Configure logging
logging.basicConfig(level=logging.INFO, format='[%(asctime)s] %(message)s')

# =============================================================================
# GLOBAL CONNECTION POOLS
# =============================================================================
_http_client = None
_http_client_lock = asyncio.Lock()

async def get_http_client() -> httpx.AsyncClient:
    global _http_client
    if _http_client is not None and not _http_client.is_closed:
        return _http_client
    async with _http_client_lock:
        if _http_client is not None and not _http_client.is_closed:
            return _http_client
        _http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(60.0, connect=10.0),
            limits=httpx.Limits(max_keepalive_connections=20, max_connections=50),
            http2=True,
            verify=False
        )
        logging.info("[HTTP] Created new HTTP client pool")
    return _http_client

async def close_http_client():
    global _http_client
    if _http_client and not _http_client.is_closed:
        await _http_client.aclose()
        _http_client = None
        logging.info("[HTTP] HTTP client pool closed")

# =============================================================================
# UTILS
# =============================================================================
class RateLimiter:
    def __init__(self, requests_per_minute: int = 60):
        self._buckets = defaultdict(lambda: {"tokens": requests_per_minute, "last": time.time()})
        self._rate = requests_per_minute

    def is_allowed(self, client_id: str) -> bool:
        bucket = self._buckets[client_id]
        now = time.time()
        elapsed = now - bucket["last"]
        bucket["tokens"] = min(self._rate, bucket["tokens"] + elapsed * (self._rate / 60))
        bucket["last"] = now
        if bucket["tokens"] >= 1:
            bucket["tokens"] -= 1
            return True
        return False

_rate_limiter = RateLimiter(requests_per_minute=60)

class SimpleCache:
    def __init__(self, default_ttl: int = 60):
        self._cache = {}
        self._ttl = default_ttl

    def get(self, key: str):
        if key in self._cache:
            value, expiry = self._cache[key]
            if time.time() < expiry:
                return value
            else:
                del self._cache[key]
        return None

    def set(self, key: str, value, ttl: int = None):
        expiry = time.time() + (ttl or self._ttl)
        self._cache[key] = (value, expiry)

_tts_cache = SimpleCache(default_ttl=3600)

class CircuitBreaker:
    def __init__(self, name: str, failure_threshold: int = 5, recovery_timeout: int = 30):
        self.name = name
        self.failures = 0
        self.threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.last_failure_time = None
        self.state = "CLOSED"

    def record_failure(self):
        self.failures += 1
        self.last_failure_time = time.time()
        if self.failures >= self.threshold:
            self.state = "OPEN"
            logging.warning(f"[CircuitBreaker:{self.name}] OPENED after {self.failures} failures")

    def record_success(self):
        if self.state == "HALF_OPEN":
            logging.info(f"[CircuitBreaker:{self.name}] Recovery successful, closing circuit")
        self.failures = 0
        self.state = "CLOSED"

    def can_execute(self) -> bool:
        if self.state == "CLOSED":
            return True
        if self.state == "OPEN":
            if time.time() - self.last_failure_time > self.recovery_timeout:
                self.state = "HALF_OPEN"
                return True
            return False
        return True

_asr_circuit = CircuitBreaker("ASR")
_tts_circuit = CircuitBreaker("TTS")
_llm_circuit = CircuitBreaker("LLM")

DEFAULT_SETTINGS = {
    "llm_api_base": os.getenv("LLM_API_BASE", "http://localhost:11434/v1"), # Default to Ollama/Local
    "llm_api_key": os.getenv("LLM_API_KEY", "EMPTY"),
    "llm_model_name": os.getenv("LLM_MODEL_NAME", "llama3"),
    "asr_server_address": os.getenv("ASR_SERVER_ADDRESS", "localhost:9000"),
    "tts_server_address": os.getenv("TTS_SERVER_ADDRESS", "localhost:8000"),
}

# =============================================================================
# LOCALE & LANGUAGE HELPERS
# =============================================================================
LOCALE_MAP = {
    'en': 'en-US', 'he': 'he-IL', 'es': 'es-ES', 'fr': 'fr-FR',
    'de': 'de-DE', 'it': 'it-IT', 'pt': 'pt-PT', 'pl': 'pl-PL',
    'tr': 'tr-TR', 'ru': 'ru-RU', 'nl': 'nl-NL', 'cs': 'cs-CZ',
    'ar': 'ar-SA', 'zh': 'zh-CN', 'ja': 'ja-JP', 'hu': 'hu-HU',
    'ko': 'ko-KR', 'hi': 'hi-IN'
}

LANGUAGE_NAMES = {
    'en': 'English', 'he': 'Hebrew', 'es': 'Spanish', 'fr': 'French',
    'de': 'German', 'it': 'Italian', 'pt': 'Portuguese', 'ru': 'Russian',
    'ar': 'Arabic', 'zh': 'Chinese', 'ja': 'Japanese'
}

def get_locale_code(lang_code):
    if not lang_code: return 'en-US'
    if '-' in lang_code: return lang_code
    return LOCALE_MAP.get(lang_code.lower(), 'en-US')

def get_language_name(lang_code):
    if not lang_code: return 'English'
    short = lang_code.split('-')[0].lower()
    return LANGUAGE_NAMES.get(short, short.upper())

# =============================================================================
# AUDIO PROCESSING
# =============================================================================
def inspect_wav_properties(file_input) -> tuple[int, int, str]:
    try:
        if isinstance(file_input, str):
            f = wave.open(file_input, 'rb')
        else:
            f = wave.open(file_input, 'rb')
        with f as wf:
            rate, channels = wf.getframerate(), wf.getnchannels()
            return rate, channels, f"Rate: {rate}Hz, Channels: {channels}"
    except Exception as e:
        return 0, 0, f"Error: {e}"

async def resample_audio_async(input_file: str, target_sample_rate: int = 16000) -> tuple[str, bool]:
    output_file = input_file.replace('.wav', f'_{target_sample_rate}.wav')
    try:
        cmd = [
            'ffmpeg', '-y', '-i', input_file,
            '-ar', str(target_sample_rate),
            '-ac', '1',
            '-loglevel', 'error',
            output_file
        ]
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        await proc.communicate()
        if proc.returncode == 0:
            return output_file, True
        return input_file, False
    except Exception:
        return input_file, False

# =============================================================================
# WHISPER ASR
# =============================================================================
async def transcribe_with_whisper(audio_input, settings: dict, source_lang: str) -> str:
    if not _asr_circuit.can_execute():
        return ""

    asr_server = settings.get('asr_server_address', '').strip()
    if not asr_server: return ""

    if not asr_server.startswith('http'):
        asr_server = f"http://{asr_server}"

    if isinstance(audio_input, bytes):
        audio_data = audio_input
    else:
        with open(audio_input, 'rb') as f:
            audio_data = f.read()

    locale = get_locale_code(source_lang)
    logging.info(f"[ASR] Transcribing ({locale})...")

    client = await get_http_client()
    try:
        files = {'file': ('audio.wav', audio_data, 'audio/wav')}
        data = {'language': locale}

        # Try common endpoints
        for endpoint in ['/v1/audio/transcriptions', '/transcribe', '/asr']:
            try:
                response = await client.post(f"{asr_server}{endpoint}", files=files, data=data)
                if response.status_code == 200:
                    res = response.json()
                    text = res.get('text', res.get('transcription', ''))
                    _asr_circuit.record_success()
                    return text.strip()
            except Exception:
                continue

    except Exception as e:
        logging.error(f"[ASR] Error: {e}")
        _asr_circuit.record_failure()

    return ""

# =============================================================================
# XTTS TTS
# =============================================================================
async def synthesize_with_xtts(text: str, settings: dict, target_lang: str) -> bytes:
    if not _tts_circuit.can_execute(): return b""

    tts_server = settings.get('tts_server_address', '').strip()
    if not tts_server: return b""
    if not tts_server.startswith('http'): tts_server = f"http://{tts_server}"

    speaker = settings.get('tts_voice', 'default')
    # Use short code for XTTS (e.g., 'en', 'es')
    lang_code = target_lang.split('-')[0].lower()

    # Cache check
    cache_key = f"{text}:{lang_code}:{speaker}"
    cached = _tts_cache.get(cache_key)
    if cached: return cached

    logging.info(f"[TTS] Synthesizing ({lang_code}): {text[:30]}...")
    client = await get_http_client()

    try:
        payload = {
            "text": text,
            "language": lang_code,
            "speaker": speaker,
            "temperature": 0.75,
            "speed": 1.0
        }

        audio_buffer = bytearray()
        async with client.stream("POST", f"{tts_server}/tts/wav", json=payload) as response:
            if response.status_code == 200:
                async for chunk in response.aiter_bytes():
                    audio_buffer.extend(chunk)

                if len(audio_buffer) > 0:
                    _tts_circuit.record_success()
                    result = bytes(audio_buffer)
                    if len(result) < 500000:
                        _tts_cache.set(cache_key, result)
                    return result
    except Exception as e:
        logging.error(f"[TTS] Error: {e}")
        _tts_circuit.record_failure()

    return b""

async def stream_tts_for_sentence(websocket, text, settings, target_lang):
    audio_data = await synthesize_with_xtts(text, settings, target_lang)
    if audio_data:
        # Stream in 8KB chunks
        chunk_size = 8192
        for i in range(0, len(audio_data), chunk_size):
            await websocket.send(audio_data[i:i + chunk_size])

# =============================================================================
# LLM TRANSLATION
# =============================================================================
async def translate_text(text: str, source_lang: str, target_lang: str, settings: dict) -> str:
    """Uses LLM to translate text"""
    if not text or not text.strip(): return ""

    llm_base = settings.get('llm_api_base')
    if not llm_base: return text # Fallback to echo

    if not llm_base.startswith('http'): llm_base = f"http://{llm_base}"
    llm_base = llm_base.rstrip('/')

    source_name = get_language_name(source_lang)
    target_name = get_language_name(target_lang)

    prompt = f"""You are a professional simultaneous interpreter.
Translate the following text from {source_name} to {target_name}.
Do not add any explanations, notes, or extra text. Output ONLY the translation.

Text to translate: "{text}"
Translation:"""

    logging.info(f"[LLM] Translating '{text}' ({source_name} -> {target_name})")

    client = await get_http_client()
    try:
        payload = {
            "model": settings.get('llm_model_name'),
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0.3,
            "max_tokens": 200,
            "stream": False
        }

        response = await client.post(
            f"{llm_base}/chat/completions",
            headers={"Authorization": f"Bearer {settings.get('llm_api_key')}"},
            json=payload
        )

        if response.status_code == 200:
            res = response.json()
            translation = res['choices'][0]['message']['content'].strip()
            # Remove quotes if LLM added them
            if translation.startswith('"') and translation.endswith('"'):
                translation = translation[1:-1]
            logging.info(f"[LLM] Result: {translation}")
            return translation
    except Exception as e:
        logging.error(f"[LLM] Translation error: {e}")

    return text # Fallback

# =============================================================================
# MAIN PIPELINE
# =============================================================================
async def main_pipeline(websocket, audio_bytes, settings):
    # Extract translation settings
    source_lang = settings.get('source_lang', 'en')
    target_lang = settings.get('target_lang', 'es')

    logging.info(f"Pipeline started: {source_lang} -> {target_lang}")

    temp_file = None
    resampled_file = None

    try:
        # Check audio
        audio_io = io.BytesIO(audio_bytes)
        rate, _, _ = inspect_wav_properties(audio_io)

        if rate != 16000:
            with tempfile.NamedTemporaryFile(delete=False, suffix=".wav") as tmp:
                temp_file = tmp.name
                tmp.write(audio_bytes)
            resampled_file, _ = await resample_audio_async(temp_file, 16000)
            transcript = await transcribe_with_whisper(resampled_file, settings, source_lang)
        else:
            transcript = await transcribe_with_whisper(audio_bytes, settings, source_lang)

        if not transcript or len(transcript.strip()) < 2:
            logging.info("[Pipeline] Empty or noise transcript")
            await websocket.send("__END_OF_STREAM__")
            return

        logging.info(f"[Pipeline] Transcript: {transcript}")

        # Send transcript to UI for display (optional, but good for feedback)
        await websocket.send(json.dumps({
            "type": "transcript",
            "text": transcript,
            "lang": source_lang
        }))

        # Translate
        translation = await translate_text(transcript, source_lang, target_lang, settings)

        # Send translation to UI
        await websocket.send(json.dumps({
            "type": "translation",
            "text": translation,
            "lang": target_lang
        }))

        # TTS
        await stream_tts_for_sentence(websocket, translation, settings, target_lang)

        await websocket.send("__END_OF_STREAM__")

    except Exception as e:
        logging.error(f"[Pipeline] Error: {e}\n{traceback.format_exc()}")
        try:
            await websocket.send(f"Error: {str(e)}")
        except: pass
    finally:
        # Cleanup
        for f in [temp_file, resampled_file]:
            if f and os.path.exists(f):
                try: os.remove(f)
                except: pass

async def handler(websocket):
    client_id = str(websocket.remote_address)
    if not _rate_limiter.is_allowed(client_id):
        return

    logging.info(f"Client connected: {client_id}")
    current_settings = DEFAULT_SETTINGS.copy()

    try:
        # First message is config
        config_msg = await websocket.recv()
        try:
            config = json.loads(config_msg)
            current_settings.update(config)
            logging.info(f"Config loaded. Session: {config.get('session_id')}")
        except:
            logging.error("Failed to parse config")
            return

        # Next message is audio
        audio_bytes = await websocket.recv()
        if isinstance(audio_bytes, bytes):
            await main_pipeline(websocket, audio_bytes, current_settings)

    except websockets.ConnectionClosed:
        logging.info("Client disconnected")
    except Exception as e:
        logging.error(f"Handler error: {e}")

async def main():
    port = 8765
    logging.info(f"Starting Translator Server on port {port}")
    await get_http_client()
    async with websockets.serve(handler, "0.0.0.0", port, max_size=50 * 1024 * 1024):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
