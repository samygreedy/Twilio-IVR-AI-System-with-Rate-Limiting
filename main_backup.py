# main.py - ENTERPRISE PRODUCTION v12 - OFFICIAL METHOD
import os
import sys

# Suppress Google ALTS warnings
os.environ['GRPC_ENABLE_FORK_SUPPORT'] = '1'

import hmac
import hashlib
import binascii
import asyncio
import json
import logging
import base64
import traceback
import re
import urllib.parse
from typing import Optional, Dict
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect, Depends, Form, HTTPException
from fastapi.responses import Response
from twilio.twiml.voice_response import VoiceResponse, Gather, Start
from twilio.rest import Client as TwilioClient

from google.cloud import speech, texttospeech
import openai

from logging.handlers import RotatingFileHandler, QueueHandler, QueueListener
from queue import SimpleQueue

# Load environment variables with python-dotenv
try:
    from dotenv import load_dotenv
    load_dotenv(override=True)
    print("✅ Loaded environment variables from .env file")
except ImportError:
    print("⚠️ WARNING: python-dotenv not installed")

Path("logs").mkdir(exist_ok=True)
Path("Full_Transparency").mkdir(exist_ok=True)  # NEW: Transparency folder

# Logging setup
LOG_FILE = "logs/twilio_router.log"
logger = logging.getLogger("TwilioRouter")
logger.setLevel(logging.INFO)
logger.propagate = False

formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")

file_handler = RotatingFileHandler(LOG_FILE, maxBytes=10_000_000, backupCount=5, encoding='utf-8')
file_handler.setFormatter(formatter)
console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)

log_queue = SimpleQueue()
logger.addHandler(QueueHandler(log_queue))
listener = QueueListener(log_queue, file_handler, console_handler)
listener.start()

DEBUG_FILE = "logs/debug.log"
debug_logger = logging.getLogger("Debug")
debug_logger.setLevel(logging.DEBUG)
debug_logger.propagate = False

debug_file_handler = RotatingFileHandler(DEBUG_FILE, maxBytes=10_000_000, backupCount=5, encoding='utf-8')
debug_file_handler.setFormatter(formatter)
debug_console = logging.StreamHandler(sys.stdout)
debug_console.setFormatter(formatter)

debug_queue = SimpleQueue()
debug_logger.addHandler(QueueHandler(debug_queue))
debug_listener = QueueListener(debug_queue, debug_file_handler, debug_console)
debug_listener.start()

AI_FILE = "logs/ai_interactions.log"
ai_logger = logging.getLogger("AI")
ai_logger.setLevel(logging.INFO)
ai_logger.propagate = False

ai_file_handler = RotatingFileHandler(AI_FILE, maxBytes=10_000_000, backupCount=5, encoding='utf-8')
ai_file_handler.setFormatter(formatter)
ai_console = logging.StreamHandler(sys.stdout)
ai_console.setFormatter(formatter)

ai_queue = SimpleQueue()
ai_logger.addHandler(QueueHandler(ai_queue))
ai_listener = QueueListener(ai_queue, ai_file_handler, ai_console)
ai_listener.start()

# NEW: Full Transparency logger
TRANSPARENCY_FILE = "Full_Transparency/complete_behavior.log"
transparency_logger = logging.getLogger("Transparency")
transparency_logger.setLevel(logging.DEBUG)
transparency_logger.propagate = False

transparency_handler = RotatingFileHandler(TRANSPARENCY_FILE, maxBytes=20_000_000, backupCount=10, encoding='utf-8')
transparency_handler.setFormatter(formatter)
transparency_logger.addHandler(transparency_handler)

logger.info("✅ TwilioRouter logger initialized")
debug_logger.info("✅ Debug logger initialized")
ai_logger.info("✅ AI logger initialized")
transparency_logger.info("✅ Transparency logger initialized")  # NEW

for handler in [file_handler, debug_file_handler, ai_file_handler, transparency_handler]:
    handler.flush()

# Load Google credentials
GOOGLE_CREDS_PATH = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
if GOOGLE_CREDS_PATH:
    paths_to_try = [
        GOOGLE_CREDS_PATH,
        os.path.expanduser(GOOGLE_CREDS_PATH),
        GOOGLE_CREDS_PATH.replace("\\", "/"),
    ]
    
    for path in paths_to_try:
        if os.path.exists(path):
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = path
            print(f"✅ Google credentials loaded: {path[:80]}...")
            debug_logger.info(f"Google credentials found: {path}")
            break
    else:
        print(f"❌ ERROR: Google credentials NOT FOUND: {GOOGLE_CREDS_PATH}")
        debug_logger.error(f"Google credentials not found: {GOOGLE_CREDS_PATH}")
else:
    print("❌ ERROR: GOOGLE_APPLICATION_CREDENTIALS not set")
    debug_logger.error("GOOGLE_APPLICATION_CREDENTIALS not set")

# Config
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID")
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
PUBLIC_WS_HOST = os.getenv("PUBLIC_WS_HOST", "api.milespabst.com")

AUTHORIZED_NUMBER = os.getenv("AUTHORIZED_NUMBER", "+41791915140")
US_NUMBER = os.getenv("US_NUMBER", "+18778105608")
CH_NUMBER = os.getenv("CH_NUMBER", "+41445054944")

# Agent whitelist
AGENT_WHITELIST = set()

def normalize_number(n: Optional[str]) -> str:
    if not n:
        return ""
    s = re.sub(r"[^\d+]", "", str(n))
    if s.startswith("+"):
        s = "+" + re.sub(r"[^\d]", "", s[1:])
    return s

if AUTHORIZED_NUMBER:
    AGENT_WHITELIST.add(normalize_number(AUTHORIZED_NUMBER))
    debug_logger.info(f"Added primary agent: {normalize_number(AUTHORIZED_NUMBER)}")

ADDITIONAL_AGENTS = os.getenv("ADDITIONAL_AGENTS", "")
if ADDITIONAL_AGENTS:
    for num in ADDITIONAL_AGENTS.split(","):
        norm = normalize_number(num.strip())
        if norm:
            AGENT_WHITELIST.add(norm)
            debug_logger.info(f"Added agent: {norm}")

logger.info(f"Agent whitelist loaded: {len(AGENT_WHITELIST)} agents")

if OPENAI_API_KEY:
    openai.api_key = OPENAI_API_KEY

twilio_client = None
if TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN:
    try:
        twilio_client = TwilioClient(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
        print(f"✅ Twilio client initialized: {TWILIO_ACCOUNT_SID[:10]}...")
    except Exception as e:
        print(f"❌ CRITICAL: Twilio client init failed: {e}")
        debug_logger.error(f"Twilio init failed: {e}")
else:
    print("❌ CRITICAL: TWILIO_ACCOUNT_SID or TWILIO_AUTH_TOKEN not set!")

app = FastAPI()

# Runtime state
MEDIA_QUEUES: Dict[str, asyncio.Queue] = {}
CALL_SAMPLE_RATES: Dict[str, int] = {}
CALL_TRANSCRIPTS: Dict[str, list] = {}
CALL_STATE: Dict[str, str] = {}
WS_CONNECTIONS: Dict[str, WebSocket] = {}
AGENT_SELECTIONS: Dict[str, str] = {}
STREAM_MONITORS: Dict[str, bool] = {}
STREAM_SIDS: Dict[str, str] = {}

@app.on_event("startup")
async def startup_event():
    MEDIA_QUEUES.clear()
    CALL_SAMPLE_RATES.clear()
    CALL_TRANSCRIPTS.clear()
    CALL_STATE.clear()
    WS_CONNECTIONS.clear()
    AGENT_SELECTIONS.clear()
    STREAM_MONITORS.clear()
    STREAM_SIDS.clear()
    
    logger.info("=" * 80)
    logger.info("🚀 Twilio AI Router - ENTERPRISE PRODUCTION v12 - OFFICIAL METHOD")
    logger.info(f"📡 PUBLIC_WS_HOST: {PUBLIC_WS_HOST}")
    logger.info(f"📞 US_NUMBER: {US_NUMBER}")
    logger.info(f"📞 CH_NUMBER: {CH_NUMBER}")
    logger.info(f"👤 AUTHORIZED_NUMBER: {AUTHORIZED_NUMBER}")
    logger.info(f"👥 Total Agents: {len(AGENT_WHITELIST)}")
    logger.info(f"🔧 Twilio Client: {'ACTIVE' if twilio_client else 'NOT INITIALIZED'}")
    logger.info(f"🔐 Validation: ENABLED (SECURE - v12 OFFICIAL)")
    logger.info(f"📝 Main Log: {LOG_FILE}")
    logger.info(f"📝 Debug Log: {DEBUG_FILE}")
    logger.info(f"📝 AI Log: {AI_FILE}")
    logger.info(f"📝 Transparency Log: {TRANSPARENCY_FILE}")  # NEW
    logger.info("🗑️  All runtime state cleared")
    logger.info("=" * 80)
    
    transparency_logger.info("=" * 100)
    transparency_logger.info("[STARTUP] Application initialized - v12 OFFICIAL METHOD")
    transparency_logger.info(f"[STARTUP] Timestamp: {datetime.now().isoformat()}")
    transparency_logger.info("=" * 100)
    
    for handler in [file_handler, debug_file_handler, ai_file_handler, transparency_handler]:
        handler.flush()

def numbers_match(a: Optional[str], b: Optional[str]) -> bool:
    na = normalize_number(a)
    nb = normalize_number(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    return na[-10:] == nb[-10:] if len(na) >= 10 and len(nb) >= 10 else False

async def get_merged_params(request: Request) -> dict:
    """Get all params - uses cached form from validation"""
    merged = {}
    
    # Query params
    for k, v in request.query_params.items():
        merged[k] = v
    
    # Use cached form from validation (if available)
    if hasattr(request.state, 'form'):
        merged.update(request.state.form)
    else:
        # Fallback if validation was skipped
        try:
            form = await request.form()
            for k, v in list(form.items()):
                merged[k] = v
        except Exception:
            pass
    
    return merged

def log_call_event(event_type: str, call_sid: str, details: dict):
    log_entry = {
        "timestamp": datetime.now().isoformat(),
        "event": event_type,
        "call_sid": call_sid,
        **details
    }
    logger.info(f"[{event_type}] {json.dumps(log_entry)}")
    transparency_logger.info(f"[EVENT] {event_type} | CallSid: {call_sid} | {json.dumps(details)}")  # NEW


from urllib.parse import parse_qs, unquote
from twilio.request_validator import RequestValidator
import hmac
import hashlib
import base64

# ===== OFFICIAL VALIDATION FUNCTION - v12 =====
async def validate_twilio_request(request: Request):
    """
    PRODUCTION v12 - OFFICIAL TWILIO METHOD + ENHANCED LOGGING
    
    Uses:
    - FastAPI's await request.form() for parsing (handles encoding automatically)
    - Twilio's official RequestValidator.validate() method
    - Comprehensive logging to diagnose any remaining issues
    """
    
    transparency_logger.info("=" * 100)
    transparency_logger.info("[VALIDATION] ===== NEW REQUEST START (v12 - OFFICIAL METHOD) =====")
    
    # Read raw body for logging
    body_bytes = await request.body()
    body_raw = body_bytes.decode('utf-8') if body_bytes else ""
    
    # Log COMPLETE raw body to transparency
    transparency_logger.info(f"[VALIDATION] Raw body length: {len(body_raw)} bytes")
    transparency_logger.info("[VALIDATION] COMPLETE RAW BODY:")
    if len(body_raw) <= 1000:
        transparency_logger.info(f"[VALIDATION] {body_raw}")
    else:
        # Log in 1000-char chunks
        for i in range(0, len(body_raw), 1000):
            chunk = body_raw[i:i+1000]
            transparency_logger.info(f"[VALIDATION] Body[{i:05d}-{min(i+1000, len(body_raw)):05d}]: {chunk}")
    
    # Log ALL headers to transparency
    transparency_logger.info("[VALIDATION] ALL HTTP HEADERS:")
    for header_name, header_value in request.headers.items():
        transparency_logger.info(f"[VALIDATION]   {header_name}: {header_value}")
    
    # Log raw body to debug
    debug_logger.info("=" * 100)
    debug_logger.info("[AUTH] ===== VALIDATION START (v12 - OFFICIAL METHOD) =====")
    debug_logger.info(f"[AUTH] RAW BODY (first 300): {body_raw[:300]}...")
    debug_logger.info(f"[AUTH] RAW BODY LENGTH: {len(body_raw)} bytes")
    
    # Check auth token configured
    if not TWILIO_AUTH_TOKEN:
        debug_logger.error("[AUTH] No TWILIO_AUTH_TOKEN configured")
        transparency_logger.error("[VALIDATION] FAILED - No auth token configured")
        raise HTTPException(status_code=500, detail="Auth not configured")
    
    # Get signature from header
    signature = request.headers.get("X-Twilio-Signature")
    if not signature:
        debug_logger.error("[AUTH] No X-Twilio-Signature header")
        transparency_logger.error("[VALIDATION] FAILED - No signature header")
        raise HTTPException(status_code=403, detail="Missing signature")
    
    # Build URL - critical for Cloudflare Tunnel
    protocol = request.headers.get("X-Forwarded-Proto", "https")
    host = request.headers.get("Host", PUBLIC_WS_HOST)
    url = f"{protocol}://{host}{request.url.path}"
    
    # Add query string if present
    if request.url.query:
        url += f"?{request.url.query}"
        transparency_logger.info(f"[VALIDATION] Query string detected: {request.url.query}")
    
    debug_logger.info(f"[AUTH] URL: {url}")
    debug_logger.info(f"[AUTH] Signature from Twilio: {signature}")
    transparency_logger.info(f"[VALIDATION] URL: {url}")
    transparency_logger.info(f"[VALIDATION] Signature: {signature}")
    
    # Log URL construction details
    transparency_logger.info("[VALIDATION] URL CONSTRUCTION DETAILS:")
    transparency_logger.info(f"[VALIDATION]   Protocol (X-Forwarded-Proto): {protocol}")
    transparency_logger.info(f"[VALIDATION]   Host header: {host}")
    transparency_logger.info(f"[VALIDATION]   Path: {request.url.path}")
    transparency_logger.info(f"[VALIDATION]   Query: {request.url.query if request.url.query else '(none)'}")
    transparency_logger.info(f"[VALIDATION]   Final URL: {url}")
    
    # ===== OFFICIAL METHOD: Use FastAPI's form parser =====
    transparency_logger.info("[VALIDATION] ===== PARSING WITH request.form() (OFFICIAL METHOD) =====")
    
    try:
        # FastAPI's form() handles all URL decoding automatically
        form_data = await request.form()
        transparency_logger.info(f"[VALIDATION] request.form() returned {len(form_data)} parameters")
    except Exception as e:
        transparency_logger.error(f"[VALIDATION] ERROR parsing form: {str(e)}")
        debug_logger.error(f"[AUTH] ERROR parsing form: {str(e)}")
        raise HTTPException(status_code=400, detail=f"Form parsing error: {str(e)}")
    
    # Convert to dict for validator and logging
    validation_params = {key: value for key, value in form_data.items()}
    
    # Store parsed params for endpoint use
    request.state.form = validation_params
    
    debug_logger.info(f"[AUTH] Total params: {len(validation_params)}")
    transparency_logger.info(f"[VALIDATION] Total parameters: {len(validation_params)}")
    
    # Log ALL parameters to both debug and transparency
    debug_logger.info("[AUTH] ALL PARAMETERS (from request.form()):")
    transparency_logger.info("[VALIDATION] ALL PARAMETERS (from request.form()):")
    
    for k in sorted(validation_params.keys()):
        v = str(validation_params[k])
        
        # For transparency log - show EVERYTHING without truncation
        if v == '':
            transparency_logger.info(f"[VALIDATION]   {k} = '' (EMPTY)")
        else:
            # For CallToken, show more detail
            if k == 'CallToken':
                transparency_logger.info(f"[VALIDATION]   {k} = {v[:150]}... (full length: {len(v)})")
                # Check format
                if v.startswith('{'):
                    transparency_logger.info(f"[VALIDATION]     → CallToken format: JSON (starts with {{)")
                elif v.startswith('%'):
                    transparency_logger.warning(f"[VALIDATION]     → CallToken format: Still URL-encoded (starts with %)")
                    transparency_logger.warning(f"[VALIDATION]     → First 20 chars: {v[:20]}")
                else:
                    transparency_logger.warning(f"[VALIDATION]     → CallToken format: Unknown (starts with {v[0]})")
            else:
                transparency_logger.info(f"[VALIDATION]   {k} = {v}")
        
        # For debug log - truncate long values for readability
        if k in ['AccountSid', 'CallSid']:
            # Mask sensitive IDs
            debug_logger.info(f"[AUTH]   {k} = '{v[:10]}...{v[-10:]}'")
        elif k in ['ToState', 'CalledState']:
            # Show UTF-8 encoding for special chars
            debug_logger.info(f"[AUTH]   {k} = '{v}' (UTF-8: {v.encode('utf-8')})")
        elif k == 'CallToken':
            debug_logger.info(f"[AUTH]   {k} = {v[:100]}... [total length: {len(v)}]")
        elif v == '':
            debug_logger.info(f"[AUTH]   {k} = '' (empty)")
        elif len(v) > 100:
            debug_logger.info(f"[AUTH]   {k} = {v[:100]}... [length: {len(v)}]")
        else:
            debug_logger.info(f"[AUTH]   {k} = '{v}'")
    
    transparency_logger.info("[VALIDATION] ===== PARSING COMPLETE =====")
    
    # ===== USE OFFICIAL TWILIO RequestValidator =====
    transparency_logger.info("[VALIDATION] ===== VALIDATING WITH OFFICIAL RequestValidator =====")
    
    try:
        validator = RequestValidator(TWILIO_AUTH_TOKEN)
        transparency_logger.info(f"[VALIDATION] RequestValidator initialized")
        transparency_logger.info(f"[VALIDATION] AUTH_TOKEN length: {len(TWILIO_AUTH_TOKEN)} chars")
        transparency_logger.info(f"[VALIDATION] AUTH_TOKEN first 4 chars: {TWILIO_AUTH_TOKEN[:4]}...")
        
        # Call official validate method
        is_valid = validator.validate(url, validation_params, signature)
        
        transparency_logger.info(f"[VALIDATION] RequestValidator.validate() returned: {is_valid}")
        debug_logger.info(f"[AUTH] Official RequestValidator result: {is_valid}")
        
    except Exception as e:
        transparency_logger.error(f"[VALIDATION] ERROR in RequestValidator: {str(e)}")
        transparency_logger.error(f"[VALIDATION] Exception type: {type(e).__name__}")
        import traceback
        transparency_logger.error(f"[VALIDATION] Traceback: {traceback.format_exc()}")
        debug_logger.error(f"[AUTH] ERROR in RequestValidator: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Validation error: {str(e)}")
    
    # ===== ADDITIONAL DIAGNOSTICS: Manual computation for comparison =====
    transparency_logger.info("[VALIDATION] ===== MANUAL SIGNATURE COMPUTATION (FOR COMPARISON) =====")
    
    # Build the string to sign manually (for diagnostic purposes)
    data_to_sign = url
    for key in sorted(validation_params.keys()):
        data_to_sign += key + validation_params[key]
    
    transparency_logger.info(f"[VALIDATION] Manual string to sign length: {len(data_to_sign)} chars")
    transparency_logger.info(f"[VALIDATION] Manual string to sign (UTF-8 bytes): {len(data_to_sign.encode('utf-8'))} bytes")
    
    # Log the COMPLETE string in chunks
    transparency_logger.info("[VALIDATION] COMPLETE MANUAL STRING TO SIGN (500-char chunks):")
    for i in range(0, len(data_to_sign), 500):
        chunk = data_to_sign[i:i+500]
        transparency_logger.info(f"[VALIDATION] [{i:05d}-{min(i+500, len(data_to_sign)):05d}]: {chunk}")
    
    # Find CallToken in string
    calltoken_start = data_to_sign.find('CallToken')
    if calltoken_start != -1:
        calltoken_section = data_to_sign[calltoken_start:calltoken_start+200]
        transparency_logger.info(f"[VALIDATION] CallToken section in string (first 200): {calltoken_section}")
        
        # Check what comes right after "CallToken"
        after_calltoken = data_to_sign[calltoken_start+9:calltoken_start+11] if calltoken_start+11 <= len(data_to_sign) else ""
        if after_calltoken:
            transparency_logger.info(f"[VALIDATION] First 2 chars after 'CallToken': '{after_calltoken}'")
            transparency_logger.info(f"[VALIDATION] Hex: {after_calltoken.encode('utf-8').hex()}")
            
            if after_calltoken.startswith('%'):
                transparency_logger.error(f"[VALIDATION] ⚠️ CallToken still URL-encoded in string!")
            elif after_calltoken.startswith('{'):
                transparency_logger.info(f"[VALIDATION] ✓ CallToken properly decoded (starts with {{)")
    
    # Compute manual signature
    import hmac
    import hashlib
    import base64
    
    mac = hmac.new(
        TWILIO_AUTH_TOKEN.encode('utf-8'),
        data_to_sign.encode('utf-8'),
        hashlib.sha1
    )
    manual_signature = base64.b64encode(mac.digest()).decode('utf-8')
    
    transparency_logger.info(f"[VALIDATION] Manual computed signature: {manual_signature}")
    transparency_logger.info(f"[VALIDATION] Twilio provided signature: {signature}")
    transparency_logger.info(f"[VALIDATION] Manual signature matches: {manual_signature == signature}")
    
    # Character-by-character comparison if they don't match
    if manual_signature != signature:
        transparency_logger.error("[VALIDATION] ===== SIGNATURE MISMATCH DETAILS =====")
        transparency_logger.error(f"[VALIDATION] Length: Manual={len(manual_signature)}, Twilio={len(signature)}")
        
        # Compare character by character
        min_len = min(len(manual_signature), len(signature))
        for i in range(min_len):
            if manual_signature[i] != signature[i]:
                transparency_logger.error(f"[VALIDATION] First difference at position {i}:")
                transparency_logger.error(f"[VALIDATION]   Manual: '{manual_signature[i]}' (in context: {manual_signature[max(0,i-5):i+6]})")
                transparency_logger.error(f"[VALIDATION]   Twilio: '{signature[i]}' (in context: {signature[max(0,i-5):i+6]})")
                break
        
        if len(manual_signature) != len(signature):
            transparency_logger.error(f"[VALIDATION] Length mismatch: manual is {len(manual_signature)-len(signature)} chars {'longer' if len(manual_signature) > len(signature) else 'shorter'}")
    
    # Final verdict
    debug_logger.info("[AUTH] ===== VALIDATION END =====")
    debug_logger.info("=" * 100)
    
    if is_valid:
        debug_logger.info("[AUTH] ✅✅✅ VALIDATION SUCCESS (Official RequestValidator) ✅✅✅")
        transparency_logger.info("[VALIDATION] ✅ SUCCESS - Request authenticated by official RequestValidator")
        transparency_logger.info("[VALIDATION] ===== REQUEST END - AUTHENTICATED =====")
        transparency_logger.info("=" * 100)
        return
    
    # Validation failed
    debug_logger.error("[AUTH] ❌❌❌ VALIDATION FAILED (Official RequestValidator) ❌❌❌")
    transparency_logger.error("[VALIDATION] ❌ FAILED - Official RequestValidator returned False")
    
    # Additional failure diagnostics
    transparency_logger.error("[VALIDATION] ===== FAILURE DIAGNOSTICS =====")
    transparency_logger.error(f"[VALIDATION] Official validator: {is_valid}")
    transparency_logger.error(f"[VALIDATION] Manual computation matches: {manual_signature == signature}")
    
    if manual_signature == signature:
        transparency_logger.error("[VALIDATION] ⚠️ Manual signature matches but official validator failed!")
        transparency_logger.error("[VALIDATION] This suggests:")
        transparency_logger.error("[VALIDATION]   - params dict format issue")
        transparency_logger.error("[VALIDATION]   - URL format issue")
        transparency_logger.error("[VALIDATION]   - RequestValidator version issue")
    else:
        transparency_logger.error("[VALIDATION] Manual signature also doesn't match.")
        transparency_logger.error("[VALIDATION] This suggests:")
        transparency_logger.error("[VALIDATION]   - AUTH_TOKEN incorrect")
        transparency_logger.error("[VALIDATION]   - URL incorrect")
        transparency_logger.error("[VALIDATION]   - Parameter decoding issue")
        transparency_logger.error("[VALIDATION]   - Cloudflare modifying request")
    
    transparency_logger.error("[VALIDATION] ===== REQUEST END - REJECTED =====")
    transparency_logger.error("=" * 100)
    raise HTTPException(status_code=403, detail="Invalid signature")
    """
    PRODUCTION v11 - PROPERLY FIXED VALIDATION
    
    KEY FIX: Uses raw body parsing with single URL decode to match Twilio's signature creation.
    NO double-decoding of CallToken or any other parameters.
    
    COMPLETE TRANSPARENCY: Logs EVERYTHING to transparency file for debugging.
    """
    
    transparency_logger.info("=" * 100)
    transparency_logger.info("[VALIDATION] ===== NEW REQUEST START =====")
    
    # Read raw body
    body_bytes = await request.body()
    body_raw = body_bytes.decode('utf-8') if body_bytes else ""
    
    # Log COMPLETE raw body to transparency (in chunks if needed)
    transparency_logger.info(f"[VALIDATION] Raw body length: {len(body_raw)} bytes")
    transparency_logger.info("[VALIDATION] COMPLETE RAW BODY:")
    if len(body_raw) <= 1000:
        transparency_logger.info(f"[VALIDATION] {body_raw}")
    else:
        # Log in 1000-char chunks
        for i in range(0, len(body_raw), 1000):
            chunk = body_raw[i:i+1000]
            transparency_logger.info(f"[VALIDATION] Body[{i:05d}-{min(i+1000, len(body_raw)):05d}]: {chunk}")
    
    # Log ALL headers to transparency
    transparency_logger.info("[VALIDATION] ALL HTTP HEADERS:")
    for header_name, header_value in request.headers.items():
        transparency_logger.info(f"[VALIDATION]   {header_name}: {header_value}")
    
    # Log raw body to debug
    debug_logger.info("=" * 100)
    debug_logger.info("[AUTH] ===== VALIDATION START (v11 FIXED) =====")
    debug_logger.info(f"[AUTH] RAW BODY (first 300): {body_raw[:300]}...")
    debug_logger.info(f"[AUTH] RAW BODY LENGTH: {len(body_raw)} bytes")
    
    # Parse for app use - store in request state
    body_form_decoded = {}
    if body_raw:
        try:
            parsed = parse_qs(body_raw, keep_blank_values=True)
            body_form_decoded = {k: v[0] if v else '' for k, v in parsed.items()}
        except Exception as e:
            debug_logger.error(f"[AUTH] Parse error: {e}")
            transparency_logger.error(f"[VALIDATION] Parse error: {e}")
    
    request.state.form = body_form_decoded
    
    # Check auth token configured
    if not TWILIO_AUTH_TOKEN:
        debug_logger.error("[AUTH] No TWILIO_AUTH_TOKEN configured")
        transparency_logger.error("[VALIDATION] FAILED - No auth token configured")
        raise HTTPException(status_code=500, detail="Auth not configured")
    
    # Get signature from header
    signature = request.headers.get("X-Twilio-Signature")
    if not signature:
        debug_logger.error("[AUTH] No X-Twilio-Signature header")
        transparency_logger.error("[VALIDATION] FAILED - No signature header")
        raise HTTPException(status_code=403, detail="Missing signature")
    
    # Build URL
    protocol = request.headers.get("X-Forwarded-Proto", "https")
    host = request.headers.get("Host", PUBLIC_WS_HOST)
    url = f"{protocol}://{host}{request.url.path}"
    if request.url.query:
        url += f"?{request.url.query}"
    
    debug_logger.info(f"[AUTH] URL: {url}")
    debug_logger.info(f"[AUTH] Signature from Twilio: {signature}")
    transparency_logger.debug(f"[VALIDATION] URL: {url}")
    transparency_logger.debug(f"[VALIDATION] Signature: {signature}")
    
    # ===== CRITICAL FIX - PROPER VALIDATION PARAMS =====
    # Parse body manually to control URL decoding precisely
    validation_params = {}
    
    # Add query params (already decoded by FastAPI)
    for k, v in request.query_params.items():
        validation_params[k] = v
    
    # Parse body: URL-decode each parameter
    # CRITICAL: CallToken is DOUBLE-ENCODED by Twilio, so decode until clean
    transparency_logger.info("[VALIDATION] ===== PARSING & DECODING PARAMETERS =====")
    
    if body_raw:
        for pair in body_raw.split('&'):
            if '=' in pair:
                key, value = pair.split('=', 1)
                
                # Log the RAW key=value pair
                transparency_logger.info(f"[VALIDATION] RAW PAIR: {key}={value[:80]}{'...' if len(value) > 80 else ''}")
                
                # Decode key
                decoded_key = unquote(key)
                
                # Decode value - keep decoding if still URL-encoded
                original_value = value
                decoded_value = unquote(value)
                decode_count = 1
                
                # Track decode progression for detailed logging
                decode_steps = [f"Step 0 (raw): {original_value[:80]}{'...' if len(original_value) > 80 else ''}"]
                decode_steps.append(f"Step 1 (decode): {decoded_value[:80]}{'...' if len(decoded_value) > 80 else ''}")
                
                # Check if value is still URL-encoded (contains % followed by hex digits)
                # This handles CallToken which Twilio double-encodes
                while '%' in decoded_value and any(c in decoded_value for c in ['%2', '%3', '%5', '%7']):
                    previous = decoded_value
                    decoded_value = unquote(decoded_value)
                    decode_count += 1
                    decode_steps.append(f"Step {decode_count} (decode): {decoded_value[:80]}{'...' if len(decoded_value) > 80 else ''}")
                    
                    # Stop if decoding didn't change anything (prevents infinite loop)
                    if decoded_value == previous:
                        transparency_logger.warning(f"[VALIDATION] DECODE LOOP DETECTED for {decoded_key} - stopping")
                        break
                
                # Log detailed decode progression if multiple decodes
                if decode_count > 1:
                    transparency_logger.info(f"[VALIDATION] MULTI-DECODE: {decoded_key} decoded {decode_count} times")
                    for step in decode_steps:
                        transparency_logger.info(f"[VALIDATION]   {step}")
                
                # For CallToken specifically, log the first 150 chars of final value
                if decoded_key == 'CallToken':
                    transparency_logger.info(f"[VALIDATION] CallToken FINAL (first 150): {decoded_value[:150]}...")
                    transparency_logger.info(f"[VALIDATION] CallToken FINAL length: {len(decoded_value)}")
                    # Check if it starts with { (should be JSON)
                    if decoded_value.startswith('{'):
                        transparency_logger.info(f"[VALIDATION] CallToken FINAL format: Valid JSON start ✓")
                    else:
                        transparency_logger.error(f"[VALIDATION] CallToken FINAL format: Does NOT start with {{ - still encoded?")
                        transparency_logger.error(f"[VALIDATION] CallToken first char ord: {ord(decoded_value[0]) if decoded_value else 'empty'}")
                
                validation_params[decoded_key] = decoded_value
    
    transparency_logger.info("[VALIDATION] ===== PARSING COMPLETE =====")
    
    debug_logger.info(f"[AUTH] Total params: {len(validation_params)}")
    transparency_logger.info(f"[VALIDATION] Total parameters: {len(validation_params)}")
    
    # Log ALL parameters to both debug and transparency
    debug_logger.info("[AUTH] ALL PARAMETERS:")
    transparency_logger.info("[VALIDATION] ALL PARAMETERS (DECODED ONCE):")
    
    for k in sorted(validation_params.keys()):
        v = str(validation_params[k])
        
        # For transparency log - show EVERYTHING without truncation
        if v == '':
            transparency_logger.info(f"[VALIDATION]   {k} = '' (EMPTY)")
        else:
            transparency_logger.info(f"[VALIDATION]   {k} = {v}")
        
        # For debug log - truncate long values for readability
        if k in ['AccountSid', 'CallSid']:
            # Mask sensitive IDs
            debug_logger.info(f"[AUTH]   {k} = '{v[:10]}...{v[-10:]}'")
        elif k in ['ToState', 'CalledState']:
            # Show UTF-8 encoding for special chars
            debug_logger.info(f"[AUTH]   {k} = '{v}' (UTF-8: {v.encode('utf-8')})")
        elif k == 'CallToken':
            debug_logger.info(f"[AUTH]   {k} = {v[:100]}... [total length: {len(v)}]")
        elif v == '':
            debug_logger.info(f"[AUTH]   {k} = '' (empty)")
        elif len(v) > 100:
            debug_logger.info(f"[AUTH]   {k} = {v[:100]}... [length: {len(v)}]")
        else:
            debug_logger.info(f"[AUTH]   {k} = '{v}'")
    
    # Build the string to sign (Twilio algorithm)
    data_to_sign = url
    for key in sorted(validation_params.keys()):
        data_to_sign += key + str(validation_params[key])
    
    debug_logger.info(f"[AUTH] String to sign length: {len(data_to_sign)} chars")
    debug_logger.info(f"[AUTH] String to sign (UTF-8 bytes): {len(data_to_sign.encode('utf-8'))} bytes")
    
    transparency_logger.info(f"[VALIDATION] String to sign length: {len(data_to_sign)} chars")
    transparency_logger.info(f"[VALIDATION] String to sign (UTF-8 bytes): {len(data_to_sign.encode('utf-8'))} bytes")
    
    # Log the COMPLETE string in chunks to transparency (always visible at INFO level)
    transparency_logger.info("[VALIDATION] ===== COMPLETE STRING TO SIGN (500-char chunks) =====")
    for i in range(0, len(data_to_sign), 500):
        chunk = data_to_sign[i:i+500]
        transparency_logger.info(f"[VALIDATION] [{i:05d}-{min(i+500, len(data_to_sign)):05d}]: {chunk}")
    
    # Compute HMAC-SHA1 signature
    mac = hmac.new(
        TWILIO_AUTH_TOKEN.encode('utf-8'),
        data_to_sign.encode('utf-8'),
        hashlib.sha1
    )
    computed = base64.b64encode(mac.digest()).decode('utf-8')
    
    debug_logger.info(f"[AUTH] Computed signature: {computed}")
    debug_logger.info(f"[AUTH] Twilio signature:   {signature}")
    debug_logger.info(f"[AUTH] Signatures match:   {computed == signature}")
    
    transparency_logger.info(f"[VALIDATION] Computed: {computed}")
    transparency_logger.info(f"[VALIDATION] Received: {signature}")
    transparency_logger.info(f"[VALIDATION] Match: {computed == signature}")
    
    # Try Twilio's validator as backup
    try:
        validator = RequestValidator(TWILIO_AUTH_TOKEN)
        result = validator.validate(url, validation_params, signature)
        debug_logger.info(f"[AUTH] Twilio RequestValidator: {result}")
        transparency_logger.info(f"[VALIDATION] Twilio validator: {result}")
    except Exception as e:
        debug_logger.warning(f"[AUTH] Twilio RequestValidator failed: {e}")
        result = False
    
    debug_logger.info("[AUTH] ===== VALIDATION END =====")
    debug_logger.info("=" * 100)
    
    # Accept if either method validates
    if result or computed == signature:
        debug_logger.info("[AUTH] ✅✅✅ VALIDATION SUCCESS ✅✅✅")
        transparency_logger.info("[VALIDATION] ✅ SUCCESS - Request is authentic")
        transparency_logger.info("[VALIDATION] ===== REQUEST END - AUTHENTICATED =====")
        transparency_logger.info("=" * 100)
        return
    
    # Validation failed
    debug_logger.error("[AUTH] ❌❌❌ VALIDATION FAILED ❌❌❌")
    transparency_logger.error("[VALIDATION] ❌ FAILED - Invalid signature")
    transparency_logger.error("[VALIDATION] ===== REQUEST END - REJECTED =====")
    transparency_logger.error("=" * 100)
    raise HTTPException(status_code=403, detail="Invalid signature")


# NEW: Root endpoint to fix 404 errors
@app.get("/")
async def root():
    """Root endpoint for health checks"""
    return {"status": "running", "version": "v12", "service": "Twilio AI Router"}


@app.post("/voice-diagnostic")
async def voice_diagnostic(request: Request):
    """Logs complete request data to debug.log"""
    body_bytes = await request.body()
    body_str = body_bytes.decode('utf-8')
    
    diagnostic_data = {
        "url": str(request.url),
        "host": request.headers.get("Host"),
        "x_forwarded_proto": request.headers.get("X-Forwarded-Proto"),
        "signature": request.headers.get("X-Twilio-Signature"),
        "body_raw": body_str,
        "body_length": len(body_str),
        "query_params": dict(request.query_params)
    }
    
    # Log to debug.log file
    debug_logger.info("=" * 100)
    debug_logger.info("[DIAGNOSTIC] COMPLETE TWILIO REQUEST DATA:")
    debug_logger.info(json.dumps(diagnostic_data, indent=2))
    debug_logger.info("=" * 100)
    
    transparency_logger.info("[DIAGNOSTIC] Request logged")
    transparency_logger.debug(f"[DIAGNOSTIC] Data: {json.dumps(diagnostic_data, indent=2)}")
    
    return {"status": "logged"}

    
async def monitor_stream_start(call_sid: str, timeout: float = 8.0):
    if not call_sid:
        logger.warning("[MONITOR] Called without call_sid")
        return False
    
    STREAM_MONITORS[call_sid] = True
    log_call_event("MONITOR_START", call_sid, {"timeout": timeout})
    
    waited = 0.0
    interval = 0.3
    
    while waited < timeout:
        if call_sid in WS_CONNECTIONS:
            log_call_event("MONITOR_SUCCESS", call_sid, {"waited": waited})
            STREAM_MONITORS.pop(call_sid, None)
            return True
        await asyncio.sleep(interval)
        waited += interval
    
    log_call_event("MONITOR_TIMEOUT", call_sid, {"waited": waited})
    
    if twilio_client:
        try:
            fallback_vr = VoiceResponse()
            fallback_vr.say("We're experiencing technical difficulties. Transferring you to an agent.")
            fallback_vr.dial(AUTHORIZED_NUMBER)
            twilio_client.calls(call_sid).update(twiml=str(fallback_vr))
            log_call_event("MONITOR_FALLBACK_SUCCESS", call_sid, {})
        except Exception as e:
            log_call_event("MONITOR_FALLBACK_FAILED", call_sid, {"error": str(e)})
    
    STREAM_MONITORS.pop(call_sid, None)
    return False

def detect_agent_call(from_number: str, to_number: str, all_params: dict, call_sid: str) -> bool:
    norm_from = normalize_number(from_number)
    norm_to = normalize_number(to_number)
    norm_us = normalize_number(US_NUMBER)
    norm_ch = normalize_number(CH_NUMBER)
    
    log_call_event("DETECT_AGENT_START", call_sid, {
        "from_raw": from_number,
        "to_raw": to_number,
        "from_norm": norm_from,
        "to_norm": norm_to
    })
    
    from_is_agent = norm_from in AGENT_WHITELIST
    
    if not from_is_agent:
        log_call_event("DETECT_NOT_AGENT", call_sid, {"reason": "not_in_whitelist"})
        return False
    
    to_is_us = numbers_match(to_number, US_NUMBER)
    to_is_ch = numbers_match(to_number, CH_NUMBER)
    to_is_did = to_is_us or to_is_ch
    
    did_in_params = False
    us_tail = norm_us[-7:] if len(norm_us) >= 7 else norm_us
    ch_tail = norm_ch[-7:] if len(norm_ch) >= 7 else norm_ch
    
    for key, val in all_params.items():
        val_str = str(val)
        if us_tail in val_str or ch_tail in val_str:
            did_in_params = True
            break
    
    is_agent = from_is_agent and (to_is_did or did_in_params)
    
    log_call_event("DETECT_RESULT", call_sid, {"is_agent": is_agent})
    
    return is_agent

@app.post("/voice")
async def inbound_call(request: Request, _: any = Depends(validate_twilio_request)):
    merged = await get_merged_params(request)
    
    from_number = merged.get("From") or merged.get("from") or ""
    to_number = merged.get("To") or merged.get("to") or ""
    call_sid = merged.get("CallSid") or merged.get("callSid") or ""
    
    log_call_event("INBOUND_CALL", call_sid, {
        "from": from_number,
        "to": to_number
    })
    
    if call_sid and call_sid in CALL_STATE:
        cached_state = CALL_STATE[call_sid]
        is_agent = cached_state == "agent_inbound"
    else:
        is_agent = detect_agent_call(from_number, to_number, merged, call_sid)
        if call_sid:
            CALL_STATE[call_sid] = "agent_inbound" if is_agent else "customer_inbound"
    
    vr = VoiceResponse()
    
    if is_agent:
        gather = Gather(num_digits=1, action="/agent-choice", method="POST", timeout=30)
        gather.say("Welcome agent. Press 1 for U S masking. Press 2 for Swiss masking.")
        vr.append(gather)
        vr.say("No input received.")
        vr.redirect("/voice")
    else:
        gather = Gather(num_digits=1, action="/customer-choice", method="POST", timeout=30)
        gather.say("Welcome to Meta Solutions. Press 1 for A I Assistant. Press 2 for human agent.")
        vr.append(gather)
        vr.say("No input received.")
        vr.redirect("/voice")
    
    return Response(content=str(vr), media_type="application/xml")

@app.post("/agent-choice")
async def agent_choice(request: Request, Digits: Optional[str] = Form(None), _: any = Depends(validate_twilio_request)):
    merged = await get_merged_params(request)
    from_number = merged.get("From") or merged.get("from") or ""
    call_sid = merged.get("CallSid") or merged.get("callSid") or ""
    digits = Digits or merged.get("Digits") or ""
    
    log_call_event("AGENT_CHOICE", call_sid, {"from": from_number, "digits": digits})
    
    vr = VoiceResponse()
    norm_from = normalize_number(from_number)
    
    if norm_from not in AGENT_WHITELIST:
        log_call_event("AGENT_VERIFY_FAILED", call_sid, {"from": from_number})
        vr.say("Cannot verify agent status.")
        vr.redirect("/voice")
        return Response(content=str(vr), media_type="application/xml")
    
    if digits == "1":
        AGENT_SELECTIONS[norm_from] = US_NUMBER
        log_call_event("AGENT_MASK_SELECTED", call_sid, {"mask": "US"})
        gather = Gather(finish_on_key="#", action="/agent-dial?mask=us", method="POST", timeout=15)
        gather.say("You selected U S masking. Enter destination number then press pound.")
        vr.append(gather)
        vr.say("No number entered.")
        vr.redirect("/agent-choice")
    elif digits == "2":
        AGENT_SELECTIONS[norm_from] = CH_NUMBER
        log_call_event("AGENT_MASK_SELECTED", call_sid, {"mask": "CH"})
        gather = Gather(finish_on_key="#", action="/agent-dial?mask=ch", method="POST", timeout=15)
        gather.say("You selected Swiss masking. Enter destination number then press pound.")
        vr.append(gather)
        vr.say("No number entered.")
        vr.redirect("/agent-choice")
    else:
        log_call_event("AGENT_INVALID_CHOICE", call_sid, {"digits": digits})
        vr.say("Invalid choice.")
        vr.redirect("/voice")
    
    return Response(content=str(vr), media_type="application/xml")

@app.post("/agent-dial")
async def agent_dial(request: Request, mask: Optional[str] = None, Digits: Optional[str] = Form(None), _: any = Depends(validate_twilio_request)):
    merged = await get_merged_params(request)
    from_number = merged.get("From") or merged.get("from") or ""
    call_sid = merged.get("CallSid") or merged.get("callSid") or ""
    entered = Digits or merged.get("Digits") or ""
    
    if not mask:
        mask = request.query_params.get("mask", "")
    
    log_call_event("AGENT_DIAL", call_sid, {
        "from": from_number,
        "entered": entered,
        "mask": mask
    })
    
    vr = VoiceResponse()
    norm_from = normalize_number(from_number)
    
    if norm_from not in AGENT_WHITELIST:
        log_call_event("AGENT_VERIFY_FAILED", call_sid, {"from": from_number})
        vr.say("Cannot verify agent status.")
        vr.redirect("/voice")
        return Response(content=str(vr), media_type="application/xml")
    
    if not entered or len(entered.strip()) < 3:
        log_call_event("AGENT_NO_NUMBER", call_sid, {})
        gather = Gather(finish_on_key="#", action=f"/agent-dial?mask={mask}", method="POST", timeout=45)
        gather.say("Enter destination number then press pound.")
        vr.append(gather)
        vr.say("No number entered.")
        vr.redirect("/agent-choice")
        return Response(content=str(vr), media_type="application/xml")
    
    dial = entered.strip().replace(" ", "").replace("-", "").replace("(", "").replace(")", "")
    
    if not dial.startswith("+"):
        if dial.startswith("00"):
            dial = "+" + dial[2:]
        elif dial.startswith("0") and len(dial) > 1:
            dial = "+41" + dial.lstrip("0")
        else:
            dial = "+" + dial
    
    caller_id = AGENT_SELECTIONS.get(norm_from, US_NUMBER if mask == "us" else CH_NUMBER)
    tail = dial[-4:] if len(dial) >= 4 else dial
    
    log_call_event("AGENT_CONFIRM_PROMPT", call_sid, {
        "destination": dial,
        "caller_id": caller_id,
        "tail": tail
    })
    
    action_url = f"/agent-confirm?dest={dial}&callerId={caller_id}&mask={mask}"
    gather = Gather(num_digits=1, action=action_url, method="POST", timeout=10)
    gather.say(f"You entered a number ending in {' '.join(tail)}. Press 1 to confirm and place the call. Press 2 to re-enter.")
    vr.append(gather)
    vr.say("No input received.")
    vr.redirect(f"/agent-dial?mask={mask}")
    
    return Response(content=str(vr), media_type="application/xml")

@app.post("/agent-confirm")
async def agent_confirm(request: Request, Digits: Optional[str] = Form(None), dest: Optional[str] = None, callerId: Optional[str] = None, mask: Optional[str] = None, _: any = Depends(validate_twilio_request)):
    merged = await get_merged_params(request)
    from_number = merged.get("From") or merged.get("from") or ""
    call_sid = merged.get("CallSid") or merged.get("callSid") or ""
    digits = Digits or merged.get("Digits") or ""
    
    if not dest:
        dest = request.query_params.get("dest")
    if not callerId:
        callerId = request.query_params.get("callerId")
    if not mask:
        mask = request.query_params.get("mask", "")
    
    log_call_event("AGENT_CONFIRM", call_sid, {
        "from": from_number,
        "digits": digits,
        "dest": dest,
        "caller_id": callerId
    })
    
    vr = VoiceResponse()
    norm_from = normalize_number(from_number)
    
    if norm_from not in AGENT_WHITELIST:
        log_call_event("AGENT_VERIFY_FAILED", call_sid, {"from": from_number})
        vr.say("Cannot verify agent status.")
        vr.redirect("/voice")
        return Response(content=str(vr), media_type="application/xml")
    
    if digits == "1":
        log_call_event("AGENT_CALL_PLACED", call_sid, {"dest": dest, "caller_id": callerId})
        vr.say("Connecting your call now.")
        vr.dial(dest, caller_id=callerId)
    else:
        log_call_event("AGENT_REENTER", call_sid, {})
        vr.say("Returning to number selection.")
        gather = Gather(finish_on_key="#", action=f"/agent-dial?mask={mask}", method="POST", timeout=15)
        gather.say("Enter destination number then press pound.")
        vr.append(gather)
        vr.say("No number entered.")
        vr.redirect("/agent-choice")
    
    try:
        del AGENT_SELECTIONS[norm_from]
    except KeyError:
        pass
    
    return Response(content=str(vr), media_type="application/xml")

@app.post("/customer-choice")
async def customer_choice(request: Request, Digits: Optional[str] = Form(None), _: any = Depends(validate_twilio_request)):
    merged = await get_merged_params(request)
    to_number = merged.get("To") or merged.get("to") or ""
    from_number = merged.get("From") or merged.get("from") or ""
    call_sid = merged.get("CallSid") or merged.get("callSid") or ""
    digits = Digits or merged.get("Digits") or ""
    
    log_call_event("CUSTOMER_CHOICE", call_sid, {
        "from": from_number,
        "to": to_number,
        "digits": digits
    })
    
    vr = VoiceResponse()
    
    if digits == "1":
        vr.say("Now connecting you to our A I Assistant. Please wait.")
        stream_url = f"wss://{PUBLIC_WS_HOST}/stream"
        
        log_call_event("STREAM_STARTING", call_sid, {"stream_url": stream_url})
        
        start = Start()
        start.stream(url=stream_url)
        vr.append(start)
        vr.pause(length=3600)
        
        if call_sid:
            asyncio.create_task(monitor_stream_start(call_sid, timeout=8.0))
        
    elif digits == "2":
        caller_id = to_number if (numbers_match(to_number, US_NUMBER) or numbers_match(to_number, CH_NUMBER)) else CH_NUMBER
        log_call_event("CUSTOMER_TO_AGENT", call_sid, {})
        vr.say("Connecting you to a human agent now.")
        vr.dial(AUTHORIZED_NUMBER, caller_id=caller_id)
    else:
        log_call_event("CUSTOMER_INVALID_CHOICE", call_sid, {"digits": digits})
        vr.say("Invalid choice or no input. Returning to main menu.")
        vr.redirect("/voice")
    
    return Response(content=str(vr), media_type="application/xml")

@app.websocket("/stream")
async def stream_ws(ws: WebSocket):
    call_sid = None
    stream_sid = None
    q = None
    processor_task = None
    
    try:
        await ws.accept()
        ai_logger.info("[WS] Connection established")
        transparency_logger.info("[WEBSOCKET] New connection established")
        
    except Exception as e:
        logger.exception(f"[WS] Failed to accept: {e}")
        transparency_logger.error(f"[WEBSOCKET] Failed to accept: {e}")
        return
    
    try:
        while True:
            msg = await ws.receive_json()
            event = msg.get("event")
            
            if event == "start":
                start = msg.get("start", {})
                call_sid = start.get("callSid")
                stream_sid = start.get("streamSid")
                sample_rate = int(start.get("mediaFormat", {}).get("sampleRate", 8000))
                
                log_call_event("WS_START", call_sid, {
                    "stream_sid": stream_sid,
                    "sample_rate": sample_rate,
                    "custom_params": start.get("customParameters", {})
                })
                
                STREAM_SIDS[call_sid] = stream_sid
                CALL_SAMPLE_RATES[call_sid] = sample_rate
                q = asyncio.Queue()
                MEDIA_QUEUES[call_sid] = q
                WS_CONNECTIONS[call_sid] = ws
                CALL_STATE[call_sid] = "ai_session"
                CALL_TRANSCRIPTS[call_sid] = []
                
                greeting = "Hello, this is Alexandra from MetaSolutions. I'm your personal A I assistant. How can I help you today?"
                ai_logger.info(f"[GREETING] {call_sid}: {greeting}")
                
                CALL_TRANSCRIPTS[call_sid].append({
                    "role": "assistant",
                    "text": greeting,
                    "timestamp": datetime.now().isoformat()
                })
                
                audio = await synthesize_tts_google(greeting, call_sid)
                if audio:
                    await send_audio_to_twilio_ws(ws, audio, call_sid, stream_sid)
                
                processor_task = asyncio.create_task(media_processor_loop(call_sid, q, ws, stream_sid))
                
            elif event == "media":
                if not call_sid:
                    continue
                    
                payload_b64 = msg.get("media", {}).get("payload")
                if not payload_b64:
                    continue
                
                try:
                    raw = base64.b64decode(payload_b64)
                    if call_sid in MEDIA_QUEUES:
                        await MEDIA_QUEUES[call_sid].put(raw)
                except Exception as e:
                    debug_logger.warning(f"[WS] Failed to decode media for {call_sid}: {e}")
                    
            elif event == "stop":
                log_call_event("WS_STOP", call_sid or "unknown", {
                    "reason": msg.get("stop", {}).get("reason", "unknown")
                })
                if q:
                    await q.put(None)
                break
                
    except WebSocketDisconnect:
        log_call_event("WS_DISCONNECT", call_sid or "unknown", {})
        transparency_logger.info(f"[WEBSOCKET] Connection closed: {call_sid}")
        if q:
            await q.put(None)
            
    except Exception as e:
        log_call_event("WS_ERROR", call_sid or "unknown", {"error": str(e), "traceback": traceback.format_exc()})
        logger.exception(f"[WS] Exception in stream handler: {e}")
        transparency_logger.error(f"[WEBSOCKET] Error: {e}")
        if call_sid and call_sid in MEDIA_QUEUES:
            await MEDIA_QUEUES[call_sid].put(None)
            
    finally:
        if processor_task:
            processor_task.cancel()
        if call_sid:
            MEDIA_QUEUES.pop(call_sid, None)
            WS_CONNECTIONS.pop(call_sid, None)
            CALL_SAMPLE_RATES.pop(call_sid, None)
            STREAM_SIDS.pop(call_sid, None)
            log_call_event("WS_CLEANUP", call_sid, {})

async def media_processor_loop(call_sid: str, q: asyncio.Queue, ws: WebSocket, stream_sid: str):
    log_call_event("PROCESSOR_START", call_sid, {})
    
    sample_rate = CALL_SAMPLE_RATES.get(call_sid, 8000)
    buffer_parts = []
    BATCH_SECONDS = 2.5
    
    # CRITICAL: Buffer size MUST include * 2 multiplier for proper audio buffering
    # This prevents choppy audio and ensures smooth playback
    max_buffer_size = int(sample_rate * BATCH_SECONDS * 2)
    
    try:
        while True:
            try:
                chunk = await asyncio.wait_for(q.get(), timeout=BATCH_SECONDS)
            except asyncio.TimeoutError:
                chunk = None
            
            if chunk is None:
                if buffer_parts:
                    raw = b"".join(buffer_parts)
                    buffer_parts = []
                    text = await transcribe_chunk_with_google(raw, sample_rate, call_sid)
                    if text:
                        await handle_ai_turn(call_sid, text, ws, stream_sid)
                
                if chunk is None:
                    break
                continue
            
            buffer_parts.append(chunk)
            
            if sum(len(p) for p in buffer_parts) >= max_buffer_size:
                raw = b"".join(buffer_parts)
                buffer_parts = []
                text = await transcribe_chunk_with_google(raw, sample_rate, call_sid)
                if text:
                    await handle_ai_turn(call_sid, text, ws, stream_sid)
                    
    except asyncio.CancelledError:
        log_call_event("PROCESSOR_CANCELLED", call_sid, {})
    except Exception as e:
        log_call_event("PROCESSOR_ERROR", call_sid, {"error": str(e)})
        logger.exception(f"[PROCESSOR] Error for {call_sid}: {e}")
    finally:
        log_call_event("PROCESSOR_END", call_sid, {})

async def transcribe_chunk_with_google(raw_bytes: bytes, sample_rate_hz: int, call_sid: str) -> str:
    try:
        client = speech.SpeechClient()
        audio = speech.RecognitionAudio(content=raw_bytes)
        config = speech.RecognitionConfig(
            encoding=speech.RecognitionConfig.AudioEncoding.MULAW,
            sample_rate_hertz=sample_rate_hz,
            language_code="en-US",
            enable_automatic_punctuation=True,
        )
        
        loop = asyncio.get_running_loop()
        resp = await loop.run_in_executor(
            None,
            lambda: client.recognize(request={"config": config, "audio": audio})
        )
        
        texts = []
        for result in resp.results:
            if result.alternatives:
                transcript = result.alternatives[0].transcript
                texts.append(transcript)
        
        full_text = " ".join(texts).strip()
        
        if full_text:
            ai_logger.info(f"[USER] {call_sid}: {full_text}")
            log_call_event("STT_SUCCESS", call_sid, {
                "text": full_text,
                "length": len(full_text)
            })
        
        return full_text
        
    except Exception as e:
        log_call_event("STT_ERROR", call_sid, {"error": str(e)})
        logger.warning(f"[STT] Transcription failed for {call_sid}: {e}")
        return ""

async def handle_ai_turn(call_sid: str, user_text: str, ws: WebSocket, stream_sid: str):
    try:
        if not user_text or len(user_text.strip()) < 1:
            return
        
        CALL_TRANSCRIPTS[call_sid].append({
            "role": "user",
            "text": user_text,
            "timestamp": datetime.now().isoformat()
        })
        
        handover_keywords = ["human", "agent", "operator", "person", "representative", "talk to someone", "real person"]
        if any(keyword in user_text.lower() for keyword in handover_keywords):
            log_call_event("AI_HANDOVER_DETECTED", call_sid, {"trigger": user_text})
            CALL_STATE[call_sid] = "handover"
            
            response_text = "I understand you'd like to speak with a human agent. Let me transfer you now."
            audio = await synthesize_tts_google(response_text, call_sid)
            if audio:
                await send_audio_to_twilio_ws(ws, audio, call_sid, stream_sid)
            
            if twilio_client:
                try:
                    await asyncio.sleep(2)
                    handover_vr = VoiceResponse()
                    handover_vr.say("Transferring now.")
                    handover_vr.dial(AUTHORIZED_NUMBER)
                    twilio_client.calls(call_sid).update(twiml=str(handover_vr))
                    log_call_event("AI_HANDOVER_SUCCESS", call_sid, {})
                except Exception as e:
                    log_call_event("AI_HANDOVER_FAILED", call_sid, {"error": str(e)})
            return
        
        loop = asyncio.get_running_loop()
        
        def call_openai():
            try:
                messages = []
                for msg in CALL_TRANSCRIPTS.get(call_sid, [])[-10:]:
                    role = "user" if msg["role"] == "user" else "assistant"
                    messages.append({"role": role, "content": msg["text"]})
                
                if not messages or messages[-1]["role"] != "user":
                    messages.append({"role": "user", "content": user_text})
                
                response = openai.chat.completions.create(
                    model="gpt-4o-mini",
                    messages=[
                        {"role": "system", "content": "You are Alexandra, a helpful AI assistant for MetaSolutions. Be concise and friendly. Keep responses under 50 words for phone conversations."},
                        *messages
                    ],
                    temperature=0.7,
                    max_tokens=150
                )
                return response
            except Exception as e:
                logger.exception(f"[AI] OpenAI call failed for {call_sid}: {e}")
                return None
        
        response = await loop.run_in_executor(None, call_openai)
        
        if not response:
            log_call_event("AI_NO_RESPONSE", call_sid, {})
            return
        
        try:
            assistant_reply = response.choices[0].message.content
        except Exception:
            assistant_reply = "I'm sorry, I didn't quite catch that. Could you repeat?"
        
        ai_logger.info(f"[AI] {call_sid}: {assistant_reply}")
        log_call_event("AI_RESPONSE", call_sid, {"assistant_text": assistant_reply})
        
        CALL_TRANSCRIPTS[call_sid].append({
            "role": "assistant",
            "text": assistant_reply,
            "timestamp": datetime.now().isoformat()
        })
        
        audio = await synthesize_tts_google(assistant_reply, call_sid)
        if audio:
            await send_audio_to_twilio_ws(ws, audio, call_sid, stream_sid)
        
    except Exception as e:
        log_call_event("AI_TURN_ERROR", call_sid, {"error": str(e)})
        logger.exception(f"[AI] handle_ai_turn failed for {call_sid}: {e}")

async def synthesize_tts_google(text: str, call_sid: str) -> Optional[bytes]:
    try:
        client = texttospeech.TextToSpeechClient()
        synthesis_input = texttospeech.SynthesisInput(text=text)
        voice = texttospeech.VoiceSelectionParams(
            language_code="en-US",
            ssml_gender=texttospeech.SsmlVoiceGender.NEUTRAL
        )
        audio_config = texttospeech.AudioConfig(
            audio_encoding=texttospeech.AudioEncoding.MULAW,
            sample_rate_hertz=8000
        )
        
        loop = asyncio.get_running_loop()
        response = await loop.run_in_executor(
            None,
            lambda: client.synthesize_speech(
                request={
                    "input": synthesis_input,
                    "voice": voice,
                    "audio_config": audio_config
                }
            )
        )
        
        log_call_event("TTS_SUCCESS", call_sid, {"text_length": len(text)})
        return response.audio_content
        
    except Exception as e:
        log_call_event("TTS_ERROR", call_sid, {"error": str(e)})
        logger.exception(f"[TTS] Synthesis failed for {call_sid}: {e}")
        return None

async def send_audio_to_twilio_ws(ws: WebSocket, pcm_bytes: bytes, call_sid: str, stream_sid: str):
    try:
        frame_ms = 20
        sample_rate = 8000
        bytes_per_frame = int(sample_rate * frame_ms / 1000)
        
        log_call_event("AUDIO_SEND_START", call_sid, {
            "total_bytes": len(pcm_bytes),
            "frames": len(pcm_bytes) // bytes_per_frame
        })
        
        frame_count = 0
        for i in range(0, len(pcm_bytes), bytes_per_frame):
            frame = pcm_bytes[i:i + bytes_per_frame]
            
            if len(frame) < bytes_per_frame:
                frame = frame + b'\x00' * (bytes_per_frame - len(frame))
            
            payload = base64.b64encode(frame).decode("ascii")
            
            msg = {
                "event": "media",
                "streamSid": stream_sid,
                "media": {
                    "payload": payload
                }
            }
            
            await ws.send_text(json.dumps(msg))
            frame_count += 1
            await asyncio.sleep(frame_ms / 1000.0)
        
        log_call_event("AUDIO_SEND_COMPLETE", call_sid, {"frames_sent": frame_count})
        debug_logger.info(f"[AUDIO] Sent {frame_count} frames to {call_sid}")
        
    except Exception as e:
        log_call_event("AUDIO_SEND_ERROR", call_sid, {"error": str(e)})
        logger.exception(f"[AUDIO] Failed to send audio for {call_sid}: {e}")

@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "version": "v11",
        "timestamp": datetime.now().isoformat(),
        "active_calls": len(MEDIA_QUEUES),
        "active_streams": len(WS_CONNECTIONS),
        "ws_host": PUBLIC_WS_HOST,
        "twilio_client": "initialized" if twilio_client else "not_initialized",
        "total_agents": len(AGENT_WHITELIST),
        "validation": "enabled_secure_v11_fixed"
    }

@app.get("/debug/state")
async def debug_state():
    return {
        "active_media_queues": list(MEDIA_QUEUES.keys()),
        "active_ws_connections": list(WS_CONNECTIONS.keys()),
        "call_states": {k: v for k, v in CALL_STATE.items()},
        "agent_selections": {k: v for k, v in AGENT_SELECTIONS.items()},
        "sample_rates": {k: v for k, v in CALL_SAMPLE_RATES.items()},
        "stream_monitors": list(STREAM_MONITORS.keys()),
        "twilio_client_status": "initialized" if twilio_client else "not_initialized"
    }

if __name__ == "__main__":
    import uvicorn
    
    print("\n" + "=" * 80)
    print("🚀 Starting Twilio AI Router - ENTERPRISE PRODUCTION v12 - OFFICIAL METHOD")
    print(f"📡 PUBLIC_WS_HOST: {PUBLIC_WS_HOST}")
    print(f"📞 US_NUMBER: {US_NUMBER}")
    print(f"📞 CH_NUMBER: {CH_NUMBER}")
    print(f"👤 AUTHORIZED_NUMBER: {AUTHORIZED_NUMBER}")
    print(f"👥 Total Agents: {len(AGENT_WHITELIST)}")
    print(f"🔧 Twilio Client: {'✅ READY' if twilio_client else '❌ CHECK .ENV'}")
    print(f"🔐 Validation: ENABLED & SECURE (v11 FIXED)")
    print(f"📝 Logs: {LOG_FILE}, {DEBUG_FILE}, {AI_FILE}")
    print(f"📝 Transparency: {TRANSPARENCY_FILE}")
    print("=" * 80 + "\n")

    for name in logging.root.manager.loggerDict.keys():
        if name.startswith("uvicorn") or name.startswith("fastapi"):
            logging.getLogger(name).propagate = False

    for handler in [file_handler, debug_file_handler, ai_file_handler, transparency_handler]:
        try:
            handler.flush()
        except:
            pass

    logger.info("✅ TwilioRouter logging system verified before Uvicorn startup")
    
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        reload=False,
        log_level="info"
    )