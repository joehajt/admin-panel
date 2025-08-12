import os
import re
import json
import time
import logging
import configparser
import asyncio
import threading
from datetime import datetime
import urllib3
import sys
from flask import Flask, render_template, render_template_string, request, jsonify, send_file
import io
from contextlib import redirect_stdout, redirect_stderr
from flask import Flask, render_template, request, jsonify, send_file
from flask_socketio import SocketIO, emit
from flask_cors import CORS
import queue

# Wyłącz ostrzeżenia SSL
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Ścieżki plików
CONFIG_FILE = "config.ini"
PROFILES_FILE = "trading_profiles.json"

# === QUICK SETUP SCRIPT ===
def run_quick_setup():
    """Quick setup script - creates project structure"""
    print("\n🚀 Trading Bot Quick Setup")
    print("=" * 50)
    
    # Create templates directory
    if not os.path.exists('templates'):
        os.makedirs('templates')
        print("✅ Created templates/ directory")
    else:
        print("ℹ️  templates/ directory already exists")
    
    # Check if templates/index.html exists
    if not os.path.exists('templates/index.html'):
        print("❌ WARNING: templates/index.html not found!")
        print("\n📋 Please create templates/index.html with the frontend code")
        print("   You can find it in the 'trading-bot-webapp' artifact\n")
        return False
    else:
        print("✅ templates/index.html found")
        return True
    
    # Create requirements.txt if it doesn't exist
    if not os.path.exists('requirements.txt'):
        requirements = """# Core Web Framework
flask==2.3.2
flask-socketio==5.3.4
flask-cors==4.0.0

# Trading & APIs - Updated versions
pybit==5.7.0
python-telegram-bot==20.4
telethon==1.30.3

# HTTP & Security
requests==2.31.0
urllib3==2.0.4

# Async Support
python-engineio==4.7.1
python-socketio==5.9.0

# Additional Dependencies
configparser==5.3.0"""
        
        with open('requirements.txt', 'w', encoding='utf-8') as f:
            f.write(requirements)
        print("✅ Created requirements.txt")
    
    print("\n📁 Project structure ready!")
    print("\n📋 Next steps:")
    print("1. Install dependencies: pip install -r requirements.txt")
    print("2. Make sure templates/index.html exists with actual frontend code")
    print("3. Run: python app.py")
    print("=" * 50 + "\n")

# Run setup check
setup_ok = run_quick_setup()

# Import wymaganych bibliotek
try:
    from telegram import Bot, Update
    from telegram.ext import Application, CommandHandler, MessageHandler, filters, CallbackContext
    print("✅ Telegram bot library OK")
except ImportError as e:
    print(f"❌ Błąd importu Telegram: {e}")
    print("💡 Zainstaluj: pip install python-telegram-bot")

try:
    from pybit.unified_trading import HTTP
    print("✅ Pybit library OK")
except ImportError as e:
    print(f"❌ Błąd importu Pybit: {e}")
    print("💡 Zainstaluj: pip install pybit==5.7.0")

try:
    import requests
    import hmac
    import hashlib
    print("✅ Biblioteki HTTP OK")
except ImportError as e:
    print(f"❌ Błąd importu HTTP: {e}")

# NOWY IMPORT - Telethon dla forwardowania
TELETHON_AVAILABLE = False
try:
    from telethon.sync import TelegramClient
    from telethon import TelegramClient as AsyncTelegramClient, events
    from telethon.tl.types import Channel, Chat, User
    from telethon.errors import SessionPasswordNeededError, PhoneCodeInvalidError, PhoneCodeExpiredError, FloodWaitError
    print("✅ Telethon library OK")
    TELETHON_AVAILABLE = True
except ImportError as e:
    print(f"❌ Błąd importu Telethon: {e}")
    print("💡 Zainstaluj: pip install telethon")
    print("⚠️  Forwarder będzie niedostępny bez Telethon!")

# Konfiguracja logowania
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=[
        logging.FileHandler('bot_trading.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Flask app setup with explicit configuration
app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key-here-change-in-production'
app.config['JSON_AS_ASCII'] = False
app.config['JSONIFY_PRETTYPRINT_REGULAR'] = True

# Initialize CORS with explicit configuration
CORS(app, resources={
    r"/*": {
        "origins": "*",
        "methods": ["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        "allow_headers": ["Content-Type", "Authorization"]
    }
})

# Initialize SocketIO with proper configuration for Socket.IO
socketio = SocketIO(
    app, 
    cors_allowed_origins="*",
    async_mode='threading',
    logger=False,  # Disable SocketIO logging to reduce noise
    engineio_logger=False,
    ping_timeout=60,
    ping_interval=25,
    transports=['websocket', 'polling']
)

# Global message queue for real-time communication
message_queue = queue.Queue()

# Global auth queue for Telethon authentication
auth_queue = queue.Queue()
auth_response_queue = queue.Queue()


class WebSocketLogger:
    """Logger that sends messages to Socket.IO clients"""
    def __init__(self, socketio_instance, message_queue):
        self.socketio = socketio_instance
        self.message_queue = message_queue
        self.clients_connected = 0
    
    def log(self, message, level='info'):
        timestamp = datetime.now().strftime('%H:%M:%S')
        formatted_message = f"[{timestamp}] {message}"
        
        # Add to queue for potential processing
        self.message_queue.put({
            'type': 'console',
            'message': formatted_message,
            'level': level,
            'timestamp': timestamp
        })
        
        # Emit via Socket.IO if clients are connected
        try:
            if self.clients_connected > 0:
                self.socketio.emit('console_message', {
                    'message': formatted_message,
                    'level': level,
                    'timestamp': timestamp
                })
        except Exception as e:
            logger.error(f"Error emitting to Socket.IO: {e}")
        
        # Also log to file/console
        getattr(logger, level.lower(), logger.info)(message)
    
    def update_client_count(self, count):
        """Update connected client count"""
        self.clients_connected = count


# Global WebSocket logger instance
ws_logger = WebSocketLogger(socketio, message_queue)


class ProfileManager:
    """Zarządzanie profilami handlowymi"""
    
    def __init__(self):
        self.profiles = self.load_profiles()
    
    def load_profiles(self):
        """Wczytaj profile z pliku"""
        try:
            if os.path.exists(PROFILES_FILE):
                with open(PROFILES_FILE, 'r', encoding='utf-8') as f:
                    return json.load(f)
            return {}
        except Exception as e:
            logger.error(f"❌ Błąd wczytywania profili: {e}")
            return {}
    
    def save_profiles(self):
        """Zapisz profile do pliku"""
        try:
            with open(PROFILES_FILE, 'w', encoding='utf-8') as f:
                json.dump(self.profiles, f, indent=2, ensure_ascii=False)
            return True
        except Exception as e:
            logger.error(f"❌ Błąd zapisu profili: {e}")
            return False
    
    def save_profile(self, name, config_data):
        """Zapisz profil"""
        self.profiles[name] = {
            'timestamp': datetime.now().isoformat(),
            'config': config_data
        }
        return self.save_profiles()
    
    def load_profile(self, name):
        """Wczytaj profil"""
        return self.profiles.get(name, {}).get('config', {})
    
    def delete_profile(self, name):
        """Usuń profil"""
        if name in self.profiles:
            del self.profiles[name]
            return self.save_profiles()
        return False


class TelegramForwarder:
    """Zarządzanie forwarderem Telegram z Telethon - FIXED VERSION WITH PROPER ASYNC HANDLING"""
    
    def __init__(self, bot):
        self.bot = bot
        
        # Konfiguracja Telethon
        self.api_id = None
        self.api_hash = None
        self.phone_number = None
        
        # Docelowy Chat ID gdzie przekazywać wiadomości
        self.target_chat_id = None
        
        # Opcja przekazywania wszystkich wiadomości (nie tylko sygnałów)
        self.forward_all_messages = False
        
        # Klient Telethon
        self.telethon_client = None
        self.forwarder_running = False
        self.forwarder_thread = None
        
        # Monitorowane kanały
        self.monitored_channels = []
        self.available_channels = []
        
        # Console integration variables
        self.console_connection_status = "disconnected"
        self.console_last_command = None
        self.console_session_info = {}
        
        # Auth callback dla GUI
        self.auth_callback = None
        self._auth_lock = threading.Lock()
        
        # Channels cache
        self.channels_cache = {
            'channels': [],
            'last_update': None,
            'is_loading': False
        }
        
        # Session management
        self.session_name = 'forwarder_session'
        self._client_lock = threading.Lock()
        
        # Load konfiguracji
        self.load_forwarder_config()
    
    def load_forwarder_config(self):
        """Wczytaj konfigurację forwarderu - POPRAWIONE"""
        try:
            config = self.bot.config
            if config.has_section('Forwarder'):
                # Bezpiecznie wczytaj API ID
                api_id_str = config.get('Forwarder', 'api_id', fallback='')
                if api_id_str and api_id_str.isdigit():
                    self.api_id = int(api_id_str)
                else:
                    self.api_id = None
                
                self.api_hash = config.get('Forwarder', 'api_hash', fallback='')
                self.phone_number = config.get('Forwarder', 'phone_number', fallback='')
                self.target_chat_id = config.get('Forwarder', 'target_chat_id', fallback='')
                self.forward_all_messages = config.get('Forwarder', 'forward_all_messages', fallback='False').lower() == 'true'
                
                # Wczytaj monitored channels jako JSON
                channels_json = config.get('Forwarder', 'monitored_channels', fallback='[]')
                try:
                    self.monitored_channels = json.loads(channels_json)
                except:
                    self.monitored_channels = []
            
            ws_logger.log(f"📱 Forwarder config wczytana: API ID: {bool(self.api_id)}, Target Chat ID: {bool(self.target_chat_id)}, Forward All: {self.forward_all_messages}")
        except Exception as e:
            ws_logger.log(f"❌ Błąd load_forwarder_config: {e}", 'error')
    
    def save_forwarder_config(self):
        """Zapisz konfigurację forwarderu - FIXED VERSION"""
        try:
            # FIXED: Use bot's config object properly
            config = self.bot.config
            
            # Upewnij się że sekcja istnieje
            if not config.has_section('Forwarder'):
                config.add_section('Forwarder')
            
            # Zapisz wartości do sekcji Forwarder
            config.set('Forwarder', 'api_id', str(self.api_id) if self.api_id else '')
            config.set('Forwarder', 'api_hash', str(self.api_hash) if self.api_hash else '')
            config.set('Forwarder', 'phone_number', str(self.phone_number) if self.phone_number else '')
            config.set('Forwarder', 'target_chat_id', str(self.target_chat_id) if self.target_chat_id else '')
            config.set('Forwarder', 'forward_all_messages', str(self.forward_all_messages))
            config.set('Forwarder', 'monitored_channels', json.dumps(self.monitored_channels))
            
            # FIXED: Save entire config to file
            with open(CONFIG_FILE, 'w', encoding='utf-8') as configfile:
                config.write(configfile)
            
            # Also update bot's save_config to ensure consistency
            self.bot.save_config()
            
            ws_logger.log("✅ Konfiguracja forwarderu zapisana", 'success')
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd save_forwarder_config: {e}", 'error')
            return False
    
    def cleanup_old_sessions(self):
        """Clean up old session files to prevent database lock issues"""
        try:
            session_files = [f for f in os.listdir('.') if f.endswith('.session') or f.endswith('.session-journal')]
            for file in session_files:
                try:
                    os.remove(file)
                    ws_logger.log(f"🧹 Usunięto stary plik sesji: {file}")
                except:
                    pass
        except Exception as e:
            ws_logger.log(f"⚠️ Błąd czyszczenia sesji: {e}", 'warning')
    
    def initialize_telethon_client(self):
        """Inicjalizuj klienta Telethon - FIXED VERSION WITH LOCK"""
        try:
            # Check if Telethon is available
            if not TELETHON_AVAILABLE:
                ws_logger.log("❌ Telethon nie jest zainstalowany!", 'error')
                return False
            
            # Validate configuration
            if not self.api_id or not self.api_hash:
                ws_logger.log("❌ Brak API ID lub API Hash.", 'error')
                return False
            
            if not self.phone_number:
                ws_logger.log("❌ Brak numeru telefonu.", 'error')
                return False
            
            with self._client_lock:
                # Clean up existing client if any
                if self.telethon_client:
                    try:
                        # Don't try to disconnect here as it may cause event loop issues
                        self.telethon_client = None
                    except:
                        pass
                
                ws_logger.log("🔄 Inicjalizacja klienta Telethon...")
                ws_logger.log(f"   📱 Numer telefonu: {self.phone_number}")
                ws_logger.log(f"   🔑 API Hash: {'*' * 10 + self.api_hash[-5:]}")
                
                # Use unique session name to avoid conflicts
                session_name = f'{self.session_name}_{int(time.time())}'
                ws_logger.log(f"📁 Nazwa sesji: {session_name}")
                
                # Create new client
                self.telethon_client = AsyncTelegramClient(
                    session_name, 
                    self.api_id, 
                    self.api_hash.strip()
                )
                
                ws_logger.log("✅ Klient Telethon zainicjalizowany pomyślnie", 'success')
                return True
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd inicjalizacji Telethon: {e}", 'error')
            self.telethon_client = None
            return False
    
    async def _auth_code_callback(self):
        """Callback for phone code authentication"""
        try:
            # Send auth request via Socket.IO
            socketio.emit('auth_required', {'auth_type': 'code'})
            
            # Wait for response with timeout
            timeout = 120  # 2 minutes
            start_time = time.time()
            
            while time.time() - start_time < timeout:
                if not auth_queue.empty():
                    auth_data = auth_queue.get()
                    if auth_data.get('type') == 'code':
                        return auth_data.get('value')
                await asyncio.sleep(0.5)
            
            raise TimeoutError("Timeout waiting for auth code")
            
        except Exception as e:
            ws_logger.log(f"❌ Auth code callback error: {e}", 'error')
            raise
    
    async def _auth_password_callback(self):
        """Callback for 2FA password authentication"""
        try:
            # Send auth request via Socket.IO
            socketio.emit('auth_required', {'auth_type': 'password'})
            
            # Wait for response with timeout
            timeout = 120  # 2 minutes
            start_time = time.time()
            
            while time.time() - start_time < timeout:
                if not auth_queue.empty():
                    auth_data = auth_queue.get()
                    if auth_data.get('type') == 'password':
                        return auth_data.get('value')
                await asyncio.sleep(0.5)
            
            raise TimeoutError("Timeout waiting for 2FA password")
            
        except Exception as e:
            ws_logger.log(f"❌ Auth password callback error: {e}", 'error')
            raise
    
    async def connect_and_get_channels(self):
        """Połącz się i pobierz listę kanałów z obsługą 2FA - FIXED VERSION"""
        try:
            if not self.telethon_client:
                ws_logger.log("❌ Klient Telethon nie został zainicjalizowany", 'error')
                return False
            
            ws_logger.log("🔄 Łączenie z Telegram...", 'info')
            
            # Update channels cache status
            self.channels_cache['is_loading'] = True
            socketio.emit('forwarder_channels_loading', {'loading': True})
            
            try:
                # Start client with proper auth callbacks
                await self.telethon_client.start(
                    phone=self.phone_number,
                    code_callback=self._auth_code_callback,
                    password=self._auth_password_callback
                )
                ws_logger.log("✅ Połączono z Telethon", 'success')
                
            except SessionPasswordNeededError:
                ws_logger.log("🔐 Wymagane hasło 2FA", 'warning')
                password = await self._auth_password_callback()
                await self.telethon_client.start(
                    phone=self.phone_number,
                    password=password
                )
                ws_logger.log("✅ Zalogowano z hasłem 2FA", 'success')
                
            except PhoneCodeInvalidError:
                ws_logger.log("❌ Nieprawidłowy kod weryfikacyjny", 'error')
                self.channels_cache['is_loading'] = False
                socketio.emit('forwarder_channels_loading', {'loading': False})
                return False
                
            except PhoneCodeExpiredError:
                ws_logger.log("❌ Kod weryfikacyjny wygasł. Spróbuj ponownie.", 'error')
                self.channels_cache['is_loading'] = False
                socketio.emit('forwarder_channels_loading', {'loading': False})
                return False
                
            except FloodWaitError as e:
                ws_logger.log(f"❌ Zbyt wiele prób. Poczekaj {e.seconds} sekund.", 'error')
                self.channels_cache['is_loading'] = False
                socketio.emit('forwarder_channels_loading', {'loading': False})
                return False
                
            except Exception as e:
                ws_logger.log(f"❌ Błąd autoryzacji: {e}", 'error')
                self.channels_cache['is_loading'] = False
                socketio.emit('forwarder_channels_loading', {'loading': False})
                return False
            
            # Zapisz informacje o sesji
            self.console_connection_status = "connected"
            me = await self.telethon_client.get_me()
            self.console_session_info = {
                'user_id': me.id,
                'username': me.username or 'No username',
                'first_name': me.first_name or 'Unknown',
                'phone': me.phone or 'Unknown'
            }
            
            ws_logger.log(f"✅ Zalogowano jako: {self.console_session_info['first_name']} (@{self.console_session_info['username']})")
            
            # Pobierz kanały i grupy
            ws_logger.log("📋 Pobieranie listy kanałów...", 'info')
            channels = []
            
            async for dialog in self.telethon_client.iter_dialogs():
                if dialog.is_channel or dialog.is_group:
                    channel_info = {
                        'name': dialog.name,
                        'id': str(dialog.id),  # Convert to string for consistency
                        'username': dialog.entity.username if hasattr(dialog.entity, 'username') and dialog.entity.username else None,
                        'type': 'Channel' if dialog.is_channel and not dialog.is_group else 'Group',
                        'participants': getattr(dialog.entity, 'participants_count', 'Unknown'),
                        'is_monitored': any(ch['id'] == str(dialog.id) for ch in self.monitored_channels)
                    }
                    channels.append(channel_info)
                    ws_logger.log(f"   📺 {channel_info['name']} ({channel_info['type']})")
            
            self.available_channels = channels
            self.channels_cache = {
                'channels': channels,
                'last_update': datetime.now().isoformat(),
                'is_loading': False
            }
            
            # Emit channels update
            socketio.emit('forwarder_channels_update', {
                'channels': channels,
                'monitored': self.monitored_channels
            })
            
            ws_logger.log(f"✅ Pobrano {len(channels)} kanałów/grup", 'success')
            
            # Disconnect after getting channels to free up the connection
            await self.telethon_client.disconnect()
            ws_logger.log("🔌 Rozłączono po pobraniu kanałów", 'info')
            
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd connect_and_get_channels: {e}", 'error')
            self.console_connection_status = "error"
            self.channels_cache['is_loading'] = False
            socketio.emit('forwarder_channels_loading', {'loading': False})
            return False
    
    def get_channels_list(self):
        """Pobierz listę kanałów synchronicznie - FIXED VERSION"""
        try:
            ws_logger.log("📱 Rozpoczynam pobieranie kanałów...", 'info')
            
            # Clear previous channels
            self.available_channels = []
            
            # Initialize client if needed
            if not self.initialize_telethon_client():
                ws_logger.log("❌ Nie udało się zainicjalizować klienta", 'error')
                return None
            
            # Create new event loop for this thread
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            
            try:
                success = loop.run_until_complete(self.connect_and_get_channels())
                if success:
                    ws_logger.log(f"✅ Pomyślnie pobrano {len(self.available_channels)} kanałów", 'success')
                    return self.available_channels
                else:
                    ws_logger.log("❌ Nie udało się pobrać kanałów", 'error')
                    return None
            finally:
                loop.close()
                # Clean up event loop
                asyncio.set_event_loop(None)
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd get_channels_list: {e}", 'error')
            import traceback
            ws_logger.log(f"   Traceback: {traceback.format_exc()}", 'error')
            return None
    
    def get_cached_channels(self):
        """Get channels from cache or return current status"""
        return self.channels_cache
    
    def start_forwarder(self):
        """Uruchom forwarder w osobnym wątku - FIXED VERSION"""
        try:
            if self.forwarder_running:
                ws_logger.log("⚠️ Forwarder już działa", 'warning')
                return True
            
            # Check if Telethon is available
            if not TELETHON_AVAILABLE:
                ws_logger.log("❌ Telethon nie jest zainstalowany - forwarder nie może działać", 'error')
                return False
            
            # Validate configuration
            if not self.api_id or not self.api_hash:
                ws_logger.log("❌ Brak API ID lub API Hash - skonfiguruj najpierw dane Telethon", 'error')
                return False
            
            if not self.phone_number:
                ws_logger.log("❌ Brak numeru telefonu - wprowadź numer telefonu", 'error')
                return False
            
            if not self.monitored_channels:
                ws_logger.log("❌ Brak wybranych kanałów do monitorowania - najpierw pobierz i wybierz kanały", 'error')
                return False
            
            if not self.target_chat_id:
                ws_logger.log("⚠️ Brak docelowego Chat ID - używam Chat ID z bota", 'warning')
                self.target_chat_id = self.bot.telegram_chat_id
            
            if not self.target_chat_id:
                ws_logger.log("❌ Brak docelowego Chat ID do przekazywania wiadomości - skonfiguruj Chat ID", 'error')
                return False
            
            # Clean up old sessions before starting
            self.cleanup_old_sessions()
            
            self.forwarder_running = True
            self.forwarder_thread = threading.Thread(
                target=self._run_forwarder_thread,
                daemon=True
            )
            self.forwarder_thread.start()
            
            # Emit status update via Socket.IO
            socketio.emit('status_update', {'forwarder': True})
            
            ws_logger.log(f"✅ Forwarder uruchomiony - przekazuje do Chat ID: {self.target_chat_id}", 'success')
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd start_forwarder: {e}", 'error')
            self.forwarder_running = False
            return False
    
    def _run_forwarder_thread(self):
        """Run forwarder in a separate thread with its own event loop - FIXED VERSION"""
        try:
            # Create a new event loop for this thread
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            
            try:
                loop.run_until_complete(self._async_forwarder())
            finally:
                loop.close()
                asyncio.set_event_loop(None)
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd w _run_forwarder_thread: {e}", 'error')
            self.forwarder_running = False
            # Emit status update
            socketio.emit('status_update', {'forwarder': False})
    
    async def _async_forwarder(self):
        """Asynchroniczny forwarder - FIXED VERSION"""
        forwarder_client = None
        try:
            # Create a new client for forwarder with unique session
            session_name = f'forwarder_worker_{int(time.time())}'
            forwarder_client = AsyncTelegramClient(
                session_name,
                self.api_id,
                self.api_hash.strip()
            )
            
            # Connect client
            ws_logger.log("🔄 Łączenie forwardera z Telegram...", 'info')
            try:
                await forwarder_client.start(
                    phone=self.phone_number,
                    code_callback=self._auth_code_callback,
                    password=self._auth_password_callback
                )
                ws_logger.log("✅ Forwarder połączony", 'success')
            except Exception as e:
                ws_logger.log(f"❌ Błąd autoryzacji forwarderu: {e}", 'error')
                return
            
            # Lista kanałów do monitorowania z ostatnimi message_id
            monitored_channels_data = {}
            
            # Konwertuj ID kanałów na int dla Telethon
            for ch in self.monitored_channels:
                try:
                    channel_id = int(ch['id'])
                    # Pobierz ostatnią wiadomość z kanału jako punkt startowy
                    last_messages = await forwarder_client.get_messages(channel_id, limit=1)
                    last_message_id = last_messages[0].id if last_messages else 0
                    
                    monitored_channels_data[channel_id] = {
                        'name': ch['name'],
                        'last_message_id': last_message_id
                    }
                    ws_logger.log(f"📺 Kanał {ch['name']}: startowy message_id = {last_message_id}")
                except Exception as e:
                    ws_logger.log(f"❌ Błąd inicjalizacji kanału {ch.get('name', 'Unknown')}: {e}", 'error')
                    continue
            
            if not monitored_channels_data:
                ws_logger.log("❌ Brak dostępnych kanałów do monitorowania", 'error')
                await forwarder_client.disconnect()
                return
            
            ws_logger.log(f"🔍 POLLING: Monitoruję {len(monitored_channels_data)} kanałów...")
            ws_logger.log(f"📤 Przekazuję do Chat ID: {self.target_chat_id}")
            ws_logger.log("🔄 Sprawdzam nowe wiadomości co 3 sekundy...")
            
            # Emit forwarder stats
            socketio.emit('forwarder_stats', {
                'monitoring': len(monitored_channels_data),
                'target_chat_id': self.target_chat_id,
                'forward_all': self.forward_all_messages
            })
            
            # GŁÓWNA PĘTLA POLLING
            while self.forwarder_running:
                try:
                    # Sprawdź każdy monitorowany kanał
                    for channel_id, channel_data in monitored_channels_data.items():
                        try:
                            channel_name = channel_data['name']
                            last_message_id = channel_data['last_message_id']
                            
                            # Pobierz nowe wiadomości od ostatniego sprawdzenia
                            new_messages = await forwarder_client.get_messages(
                                channel_id, 
                                min_id=last_message_id, 
                                limit=10  # Limit to prevent too many messages at once
                            )
                            
                            # Przetwórz nowe wiadomości (od najstarszej do najnowszej)
                            for message in reversed(new_messages):
                                if message.id > last_message_id:  # Only process newer messages
                                    if message.text:  # Tylko wiadomości tekstowe
                                        await self.process_message(message, channel_name, forwarder_client)
                                    
                                    # Aktualizuj ostatni message_id
                                    monitored_channels_data[channel_id]['last_message_id'] = message.id
                            
                            # Log o nowych wiadomościach
                            if new_messages and len(new_messages) > 0:
                                actual_new = len([m for m in new_messages if m.id > last_message_id])
                                if actual_new > 0:
                                    ws_logger.log(f"📨 {actual_new} nowych wiadomości z {channel_name}")
                        
                        except Exception as e:
                            ws_logger.log(f"❌ Błąd sprawdzania kanału {channel_data.get('name', 'Unknown')}: {e}", 'error')
                            continue
                    
                    # Czekaj przed następnym sprawdzeniem
                    await asyncio.sleep(3)
                    
                except Exception as e:
                    ws_logger.log(f"❌ Błąd w głównej pętli polling: {e}", 'error')
                    await asyncio.sleep(10)  # Dłuższe czekanie przy błędzie
                    continue
            
            ws_logger.log("🛑 Polling forwarder zatrzymany")
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd _async_forwarder: {e}", 'error')
        finally:
            # Clean up
            if forwarder_client:
                try:
                    await forwarder_client.disconnect()
                except:
                    pass
            self.forwarder_running = False
            socketio.emit('status_update', {'forwarder': False})
    
    async def process_message(self, message, channel_name, client=None):
        """Przetwórz pojedynczą wiadomość - FIXED VERSION"""
        try:
            message_text = message.text
            
            if not message_text:
                return
            
            ws_logger.log(f"📨 Nowa wiadomość z {channel_name}: {message_text[:50]}...")
            
            # Emit message event
            socketio.emit('forwarder_message', {
                'channel': channel_name,
                'preview': message_text[:100] + '...' if len(message_text) > 100 else message_text,
                'timestamp': datetime.now().isoformat()
            })
            
            # Spróbuj sparsować jako sygnał handlowy
            signal = self.bot.parse_trading_signal(message_text)
            
            if signal:
                # TO JEST SYGNAŁ HANDLOWY
                ws_logger.log(f"✅ Rozpoznano sygnał z {channel_name}: {signal['symbol']} {signal['position_type']}", 'success')
                
                # Wyślij sygnał do docelowego Chat ID
                await self.send_to_target_chat(
                    f"🔄 FORWARDER → SYGNAŁ\n"
                    f"📺 Kanał: {channel_name}\n"
                    f"✅ Rozpoznano: {signal['symbol']} {signal['position_type'].upper()}\n"
                    f"💰 Entry: {signal['entry_price']}\n"
                    f"🎯 Targety: {len(signal['targets'])}\n"
                    f"🛑 SL: {signal['stop_loss'] or 'Brak'}\n\n"
                    f"📝 Oryginalny sygnał:\n{message_text[:500]}{'...' if len(message_text) > 500 else ''}"
                )
                
                # Automatyczne wykonanie jeśli włączone
                if self.bot.auto_execute_signals:
                    try:
                        if self.bot.bybit_client:
                            result = self.bot.execute_trade(signal)
                            ws_logger.log(f"🤖 Auto-handel z {channel_name}: {result}")
                            
                            # Wyślij powiadomienie o wykonaniu
                            await self.send_to_target_chat(
                                f"🤖 AUTO-HANDEL WYKONANY\n"
                                f"📺 Kanał: {channel_name}\n"
                                f"📊 Sygnał: {signal['symbol']} {signal['position_type'].upper()}\n"
                                f"🤖 Wynik: {result[:200]}{'...' if len(result) > 200 else ''}"
                            )
                        else:
                            ws_logger.log("❌ Brak połączenia z Bybit API", 'error')
                            await self.send_to_target_chat(
                                f"❌ AUTO-HANDEL BŁĄD\n"
                                f"📺 Kanał: {channel_name}\n"
                                f"🚫 Brak połączenia z Bybit API"
                            )
                    except Exception as e:
                        error_msg = f"❌ Błąd auto-handlu z {channel_name}: {str(e)}"
                        ws_logger.log(error_msg, 'error')
                        await self.send_to_target_chat(error_msg)
                else:
                    # Tylko powiadomienie o rozpoznaniu sygnału
                    ws_logger.log(f"ℹ️ Sygnał rozpoznany z {channel_name} (auto-handel wyłączony)")
            
            elif self.forward_all_messages:
                # NIE JEST SYGNAŁEM, ALE OPCJA "FORWARD ALL" JEST WŁĄCZONA
                ws_logger.log(f"📨 Przekazuję wszystkie wiadomości z {channel_name}")
                
                await self.send_to_target_chat(
                    f"📨 FORWARDER → Wiadomość\n"
                    f"📺 Kanał: {channel_name}\n"
                    f"📝 Treść: {message_text[:800]}{'...' if len(message_text) > 800 else ''}"
                )
            
            else:
                # NIE JEST SYGNAŁEM I OPCJA "FORWARD ALL" WYŁĄCZONA
                ws_logger.log(f"ℹ️ Wiadomość z {channel_name} nie jest sygnałem handlowym (pomijam)")
        
        except Exception as e:
            ws_logger.log(f"❌ Błąd przetwarzania wiadomości z {channel_name}: {e}", 'error')
    
    async def send_to_target_chat(self, message):
        """Wyślij wiadomość do docelowego Chat ID"""
        try:
            if not self.bot.telegram_bot or not self.target_chat_id:
                ws_logger.log("⚠️ Brak bota Telegram lub docelowego Chat ID", 'warning')
                return False
            
            await self.bot.telegram_bot.send_message(
                chat_id=self.target_chat_id,
                text=message,
                parse_mode='Markdown'
            )
            
            ws_logger.log(f"📤 Wiadomość wysłana do Chat ID: {self.target_chat_id}", 'success')
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd wysyłania do docelowego chat: {e}", 'error')
            return False
    
    def stop_forwarder(self):
        """Zatrzymaj forwarder"""
        try:
            if not self.forwarder_running:
                return True
            
            ws_logger.log("🛑 Zatrzymywanie forwarderu...")
            self.forwarder_running = False
            
            # Emit status update
            socketio.emit('status_update', {'forwarder': False})
            
            # Wait for thread to finish
            if self.forwarder_thread and self.forwarder_thread.is_alive():
                self.forwarder_thread.join(timeout=5)
            
            ws_logger.log("✅ Forwarder zatrzymany", 'success')
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd stop_forwarder: {e}", 'error')
            return False
    
    def __del__(self):
        """Cleanup przy usuwaniu obiektu"""
        try:
            # Stop forwarder if running
            if self.forwarder_running:
                self.forwarder_running = False
        except:
            pass


class PositionManager:
    """Zarządzanie pozycjami i targetami"""
    
    def __init__(self, bot):
        self.bot = bot
        self.active_positions = {}  # Symbol -> pozycja info
        self.monitoring_active = False
        self.monitor_thread = None
    
    def add_position(self, symbol, signal, order_id):
        """Dodaj pozycję do monitoringu"""
        try:
            position_info = {
                'symbol': symbol,
                'signal': signal,
                'order_id': order_id,
                'entry_price': signal['entry_price'],
                'position_type': signal['position_type'],
                'targets': signal.get('targets', {}),
                'stop_loss': signal.get('stop_loss'),
                'filled_targets': set(),
                'sl_moved_to_breakeven': False,
                'created_at': datetime.now(),
                'tp_orders': {},
                'sl_order_id': None,
                'last_price_check': None,
                'target_check_count': 0
            }
            
            self.active_positions[symbol] = position_info
            ws_logger.log(f"✅ Pozycja {symbol} dodana do monitoringu", 'success')
            
            # Emit position update via Socket.IO
            socketio.emit('message', {
                'type': 'position',
                'action': 'added',
                'position': self._position_to_dict(position_info)
            })
            
            # Automatyczne ustawienie TP i SL z opóźnieniem
            time.sleep(2)  # Poczekaj 2 sekundy
            self.setup_tp_sl_orders(symbol)
            
            return True
        except Exception as e:
            ws_logger.log(f"❌ Błąd dodawania pozycji do monitoringu: {e}", 'error')
            return False
    
    def _position_to_dict(self, position_info):
        """Convert position info to dictionary for Socket.IO"""
        return {
            'symbol': position_info['symbol'],
            'type': position_info['position_type'],
            'entry': position_info['entry_price'],
            'targets': f"{len(position_info['filled_targets'])}/{len(position_info['targets'])}",
            'sl_breakeven': position_info['sl_moved_to_breakeven'],
            'created': position_info['created_at'].strftime('%H:%M:%S'),
            'last_price': position_info.get('last_price_check', 'Unknown'),
            'checks': position_info.get('target_check_count', 0)
        }
    
    def setup_tp_sl_orders(self, symbol):
        """Ustaw zlecenia TP i SL dla pozycji"""
        try:
            if symbol not in self.active_positions:
                ws_logger.log(f"❌ Pozycja {symbol} nie istnieje w monitoringu", 'error')
                return False
            
            position = self.active_positions[symbol]
            signal = position.get('signal', {})
            
            ws_logger.log(f"🔧 Ustawianie TP/SL dla {symbol}...")
            
            # Sprawdź czy pozycja rzeczywiście istnieje
            current_size = self.get_current_position_size(symbol)
            if current_size <= 0:
                ws_logger.log(f"❌ Brak aktywnej pozycji dla {symbol} - nie można ustawić TP/SL", 'error')
                return False
            
            success_count = 0
            total_orders = 0
            
            # Ustaw Take Profit orders
            targets = signal.get('targets', {})
            if targets:
                ws_logger.log(f"🎯 Ustawianie {len(targets)} targetów dla {symbol}")
                
                # Sortuj targety po numerze
                sorted_targets = sorted(targets.items())
                
                for target_num, target_price in sorted_targets:
                    total_orders += 1
                    try:
                        success = self.set_take_profit(symbol, target_num, target_price)
                        if success:
                            success_count += 1
                            ws_logger.log(f"✅ TP{target_num} ustawiony dla {symbol} @ {target_price}", 'success')
                        else:
                            ws_logger.log(f"❌ Błąd ustawiania TP{target_num} dla {symbol}", 'error')
                    except Exception as e:
                        ws_logger.log(f"❌ Wyjątek TP{target_num} dla {symbol}: {e}", 'error')
            
            # Ustaw Stop Loss
            stop_loss = signal.get('stop_loss')
            if stop_loss:
                total_orders += 1
                try:
                    success = self.set_stop_loss(symbol, stop_loss)
                    if success:
                        success_count += 1
                        ws_logger.log(f"✅ SL ustawiony dla {symbol} @ {stop_loss}", 'success')
                    else:
                        ws_logger.log(f"❌ Błąd ustawiania SL dla {symbol}", 'error')
                except Exception as e:
                    ws_logger.log(f"❌ Wyjątek SL dla {symbol}: {e}", 'error')
            
            # Raportowanie wyników
            if total_orders > 0:
                success_rate = (success_count / total_orders) * 100
                ws_logger.log(f"📊 TP/SL dla {symbol}: {success_count}/{total_orders} ({success_rate:.0f}%)")
                return success_count > 0
            else:
                ws_logger.log(f"⚠️ Brak targetów i SL do ustawienia dla {symbol}", 'warning')
                return True
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd setup_tp_sl_orders dla {symbol}: {e}", 'error')
            return False
    
    def set_take_profit(self, symbol, target_num, target_price):
        """Ustaw Take Profit order"""
        try:
            if not self.bot.bybit_client:
                ws_logger.log("❌ Brak klienta Bybit", 'error')
                return False
            
            position = self.active_positions.get(symbol)
            if not position:
                ws_logger.log(f"❌ Brak pozycji {symbol} w monitoringu", 'error')
                return False
            
            # Walidacja Take Profit
            entry_price = position['entry_price']
            position_type = position['position_type'].lower()
            
            ws_logger.log(f"🔍 Walidacja TP{target_num} dla {symbol}:")
            ws_logger.log(f"   📊 Pozycja: {position_type.upper()}")
            ws_logger.log(f"   💰 Entry: {entry_price}")
            ws_logger.log(f"   🎯 TP{target_num}: {target_price}")
            
            # Walidacja logiczna
            if position_type == "long":
                if target_price <= entry_price:
                    error_msg = f"❌ BŁĄD TP{target_num} dla LONG {symbol}: TP ({target_price}) <= Entry ({entry_price})"
                    ws_logger.log(error_msg, 'error')
                    ws_logger.log("💡 Dla LONG: Take Profit musi być POWYŻEJ ceny wejścia!", 'warning')
                    return False
            elif position_type == "short":
                if target_price >= entry_price:
                    error_msg = f"❌ BŁĄD TP{target_num} dla SHORT {symbol}: TP ({target_price}) >= Entry ({entry_price})"
                    ws_logger.log(error_msg, 'error')
                    ws_logger.log("💡 Dla SHORT: Take Profit musi być PONIŻEJ ceny wejścia!", 'warning')
                    return False
            
            ws_logger.log(f"✅ TP{target_num} walidacja PASSED dla {position_type.upper()} {symbol}", 'success')
            
            # Pobierz aktualną wielkość pozycji
            current_position_size = self.get_current_position_size(symbol)
            if not current_position_size or current_position_size <= 0:
                ws_logger.log(f"❌ Brak aktualnej pozycji dla {symbol}", 'error')
                return False
            
            # Oblicz wielkość dla tego targetu
            total_targets = len(position['targets'])
            if total_targets == 0:
                ws_logger.log(f"❌ Brak targetów dla {symbol}", 'error')
                return False
            
            tp_qty = current_position_size / total_targets
            
            # Pobierz informacje o symbolu dla formatowania
            symbol_info = self.bot.get_symbol_info(symbol)
            if not symbol_info:
                ws_logger.log(f"❌ Nie można pobrać informacji o symbolu {symbol}", 'error')
                return False
            
            # Sformatuj wielkość zgodnie z wymaganiami
            tp_qty_formatted = self.bot.format_quantity(tp_qty, symbol_info)
            if not tp_qty_formatted:
                ws_logger.log(f"❌ Błąd formatowania wielkości {tp_qty}", 'error')
                return False
            
            side = "Sell" if position_type == "long" else "Buy"
            
            # Format ceny z pełną precyzją
            target_price_str = f"{target_price:.8f}".rstrip('0').rstrip('.')
            
            # Parametry zlecenia TP
            tp_params = {
                'category': "linear",
                'symbol': symbol,
                'side': side,
                'orderType': "Limit",
                'qty': str(tp_qty_formatted),
                'price': target_price_str,
                'positionIdx': self.bot.get_position_idx(position['position_type']),
                'reduceOnly': True,
                'timeInForce': "GTC"
            }
            
            ws_logger.log(f"📤 Ustawianie TP{target_num} dla {symbol}: {tp_params}")
            
            if self.bot.use_demo_account:
                ws_logger.log(f"🎮 DEMO: TP{target_num} {symbol} @ {target_price_str}")
                tp_response = {
                    'retCode': 0,
                    'retMsg': 'Demo TP order simulated',
                    'result': {
                        'orderId': f'DEMO_TP{target_num}_{symbol}_{int(time.time())}',
                        'orderLinkId': f'demo_tp_{target_num}'
                    }
                }
            else:
                ws_logger.log(f"💰 LIVE: TP{target_num} {symbol} @ {target_price_str}")
                tp_response = self.bot.bybit_client.place_order(**tp_params)
            
            if tp_response.get('retCode') == 0:
                tp_order_id = tp_response.get('result', {}).get('orderId')
                position['tp_orders'][target_num] = tp_order_id
                ws_logger.log(f"✅ TP{target_num} ustawiony dla {symbol}: Order ID {tp_order_id}", 'success')
                return True
            else:
                error_msg = tp_response.get('retMsg', 'Unknown error')
                ws_logger.log(f"❌ Błąd TP{target_num} dla {symbol}: {error_msg}", 'error')
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd set_take_profit dla {symbol} TP{target_num}: {e}", 'error')
            return False
    
    def set_stop_loss(self, symbol, sl_price):
        """Ustaw Stop Loss order"""
        try:
            if not self.bot.bybit_client:
                ws_logger.log("❌ Brak klienta Bybit", 'error')
                return False
            
            position = self.active_positions.get(symbol)
            if not position:
                ws_logger.log(f"❌ Brak pozycji {symbol} w monitoringu", 'error')
                return False
            
            # Walidacja SL
            entry_price = position['entry_price']
            position_type = position['position_type'].lower()
            
            ws_logger.log(f"🔍 Walidacja SL dla {symbol}:")
            ws_logger.log(f"   📊 Pozycja: {position_type.upper()}")
            ws_logger.log(f"   💰 Entry: {entry_price}")
            ws_logger.log(f"   🛑 SL: {sl_price}")
            
            # Walidacja logiczna
            if position_type == "long":
                if sl_price >= entry_price:
                    error_msg = f"❌ BŁĄD SL dla LONG {symbol}: SL ({sl_price}) >= Entry ({entry_price})"
                    ws_logger.log(error_msg, 'error')
                    ws_logger.log("💡 Dla LONG: Stop Loss musi być PONIŻEJ ceny wejścia!", 'warning')
                    return False
            elif position_type == "short":
                if sl_price <= entry_price:
                    error_msg = f"❌ BŁĄD SL dla SHORT {symbol}: SL ({sl_price}) <= Entry ({entry_price})"
                    ws_logger.log(error_msg, 'error')
                    ws_logger.log("💡 Dla SHORT: Stop Loss musi być POWYŻEJ ceny wejścia!", 'warning')
                    return False
            
            ws_logger.log(f"✅ SL walidacja PASSED dla {position_type.upper()} {symbol}", 'success')
            
            # Pobierz aktualną wielkość pozycji
            current_position_size = self.get_current_position_size(symbol)
            if not current_position_size or current_position_size <= 0:
                ws_logger.log(f"❌ Brak aktualnej pozycji dla {symbol}", 'error')
                return False
            
            # METODA 1: Set Trading Stop (zalecana dla SL)
            success = self.set_trading_stop(symbol, sl_price, position_type)
            if success:
                return True
            
            # METODA 2: Fallback - conditional order "Stop"  
            ws_logger.log(f"🔄 Fallback: conditional Stop order dla {symbol}", 'warning')
            return self.set_conditional_stop(symbol, sl_price, current_position_size, position_type)
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd set_stop_loss dla {symbol}: {e}", 'error')
            return False
    
    def set_trading_stop(self, symbol, sl_price, position_type):
        """Set Trading Stop"""
        try:
            # Format ceny z pełną precyzją
            sl_price_str = f"{sl_price:.8f}".rstrip('0').rstrip('.')
            
            trading_stop_params = {
                'category': "linear",
                'symbol': symbol,
                'stopLoss': sl_price_str,
                'positionIdx': self.bot.get_position_idx(position_type)
            }
            
            ws_logger.log(f"📤 Set Trading Stop dla {symbol}: {trading_stop_params}")
            
            if self.bot.use_demo_account:
                ws_logger.log(f"🎮 DEMO: Trading Stop {symbol} @ {sl_price_str}")
                response = {
                    'retCode': 0,
                    'retMsg': 'Demo trading stop set',
                    'result': {}
                }
            else:
                ws_logger.log(f"💰 LIVE: Trading Stop {symbol} @ {sl_price_str}")
                response = self.bot.bybit_client.set_trading_stop(**trading_stop_params)
            
            if response.get('retCode') == 0:
                position = self.active_positions[symbol]
                position['sl_order_id'] = f'TRADING_STOP_{symbol}'
                ws_logger.log(f"✅ Trading Stop ustawiony dla {symbol} @ {sl_price_str}", 'success')
                return True
            else:
                error_msg = response.get('retMsg', 'Unknown error')
                ws_logger.log(f"❌ Trading Stop błąd dla {symbol}: {error_msg}", 'error')
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd set_trading_stop dla {symbol}: {e}", 'error')
            return False
    
    def set_conditional_stop(self, symbol, sl_price, position_size, position_type):
        """Conditional Stop Order (fallback)"""
        try:
            side = "Sell" if position_type == "long" else "Buy"
            
            # Format ceny z pełną precyzją
            sl_price_str = f"{sl_price:.8f}".rstrip('0').rstrip('.')
            position_size_str = str(position_size)
            
            # Parametry dla Bybit Linear
            stop_params = {
                'category': "linear",
                'symbol': symbol,
                'side': side,
                'orderType': "Stop",
                'qty': position_size_str,
                'stopPrice': sl_price_str,
                'positionIdx': self.bot.get_position_idx(position_type),
                'reduceOnly': True,
                'timeInForce': "GTC",
                'triggerDirection': 1 if position_type == "long" else 2
            }
            
            ws_logger.log(f"📤 Conditional Stop dla {symbol}: {stop_params}")
            
            if self.bot.use_demo_account:
                ws_logger.log(f"🎮 DEMO: Conditional Stop {symbol} @ {sl_price_str}")
                response = {
                    'retCode': 0,
                    'retMsg': 'Demo conditional stop simulated',
                    'result': {'orderId': f'DEMO_STOP_{symbol}_{int(time.time())}'}
                }
            else:
                ws_logger.log(f"💰 LIVE: Conditional Stop {symbol} @ {sl_price_str}")
                response = self.bot.bybit_client.place_order(**stop_params)
            
            if response.get('retCode') == 0:
                sl_order_id = response.get('result', {}).get('orderId', 'CONDITIONAL_STOP')
                position = self.active_positions[symbol]
                position['sl_order_id'] = sl_order_id
                ws_logger.log(f"✅ Conditional Stop ustawiony dla {symbol}: {sl_order_id}", 'success')
                return True
            else:
                error_msg = response.get('retMsg', 'Unknown error')
                ws_logger.log(f"❌ Conditional Stop błąd dla {symbol}: {error_msg}", 'error')
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd set_conditional_stop dla {symbol}: {e}", 'error')
            return False
    
    def move_sl_to_breakeven(self, symbol):
        """Przenieś SL do punktu breakeven"""
        try:
            if symbol not in self.active_positions:
                ws_logger.log(f"❌ Pozycja {symbol} nie istnieje w monitoringu", 'error')
                return False
            
            position = self.active_positions[symbol]
            
            if position['sl_moved_to_breakeven']:
                ws_logger.log(f"ℹ️ SL już przeniesiony do breakeven dla {symbol}")
                return True
            
            entry_price = position['entry_price']
            position_type = position['position_type'].lower()
            
            ws_logger.log(f"💡 Rozpoczynam przenoszenie SL do breakeven dla {symbol}")
            ws_logger.log(f"   📊 Pozycja: {position_type.upper()}")
            ws_logger.log(f"   💰 Entry price (breakeven): {entry_price}")
            
            # KROK 1: Anuluj stary SL jeśli istnieje
            if position['sl_order_id']:
                ws_logger.log(f"🗑️ Anulowanie starego SL: {position['sl_order_id']}")
                cancel_success = self.cancel_sl_order(symbol, position['sl_order_id'])
                if cancel_success:
                    ws_logger.log(f"✅ Stary SL anulowany dla {symbol}", 'success')
                else:
                    ws_logger.log(f"⚠️ Nie udało się anulować starego SL dla {symbol}, kontynuuję...", 'warning')
                
                # Wyczyść ID starego SL
                position['sl_order_id'] = None
            
            # KROK 2: Ustaw nowy SL na poziomie breakeven
            ws_logger.log(f"📤 Ustawianie nowego SL na breakeven: {entry_price}")
            success = self.set_stop_loss(symbol, entry_price)
            
            if success:
                position['sl_moved_to_breakeven'] = True
                ws_logger.log(f"🎉 SUKCES! SL przeniesiony do breakeven dla {symbol} na poziom {entry_price}", 'success')
                
                # Emit position update via Socket.IO
                socketio.emit('message', {
                    'type': 'position',
                    'action': 'breakeven',
                    'symbol': symbol,
                    'entry_price': entry_price
                })
                
                # Wyślij powiadomienie przez Telegram
                if hasattr(self.bot, 'telegram_bot') and self.bot.telegram_bot and self.bot.telegram_chat_id:
                    try:
                        message = (
                            f"💡 BREAKEVEN AKTYWOWANY!\n"
                            f"📊 Symbol: {symbol}\n"
                            f"📈 Pozycja: {position_type.upper()}\n"
                            f"🎯 Pierwszy target osiągnięty!\n"
                            f"🛡️ Stop Loss przeniesiony do breakeven: {entry_price}\n"
                            f"✅ Pozycja już jest bezpieczna!"
                        )
                        
                        # Uruchom w nowym event loop
                        loop = asyncio.new_event_loop()
                        asyncio.set_event_loop(loop)
                        loop.run_until_complete(self.bot.send_telegram_message(message))
                        loop.close()
                        
                        ws_logger.log(f"📱 Powiadomienie o breakeven wysłane dla {symbol}", 'success')
                    except Exception as e:
                        ws_logger.log(f"⚠️ Nie udało się wysłać powiadomienia o breakeven: {e}", 'warning')
                
                return True
            else:
                ws_logger.log(f"❌ BŁĄD! Nie udało się ustawić nowego SL na breakeven dla {symbol}", 'error')
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd move_sl_to_breakeven dla {symbol}: {e}", 'error')
            return False
    
    def cancel_sl_order(self, symbol, order_id):
        """Anuluj zlecenie Stop Loss"""
        try:
            if not self.bot.bybit_client:
                ws_logger.log("❌ Brak klienta Bybit", 'error')
                return False
            
            # Sprawdź czy to trading stop czy conditional order
            if order_id.startswith('TRADING_STOP_'):
                ws_logger.log(f"🗑️ Anulowanie Trading Stop dla {symbol}")
                return self.cancel_trading_stop(symbol)
            else:
                ws_logger.log(f"🗑️ Anulowanie zlecenia conditional: {order_id}")
                return self.cancel_order(symbol, order_id)
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd cancel_sl_order dla {symbol}: {e}", 'error')
            return False
    
    def cancel_trading_stop(self, symbol):
        """Anuluj Trading Stop"""
        try:
            position = self.active_positions.get(symbol)
            if not position:
                return False
            
            position_type = position['position_type']
            
            # Usuń trading stop ustawiając pusty stopLoss
            trading_stop_params = {
                'category': "linear",
                'symbol': symbol,
                'stopLoss': "",  # Pusty string usuwa SL
                'positionIdx': self.bot.get_position_idx(position_type)
            }
            
            ws_logger.log(f"📤 Usuwanie Trading Stop dla {symbol}")
            
            if self.bot.use_demo_account:
                ws_logger.log(f"🎮 DEMO: Usuwanie Trading Stop {symbol}")
                response = {
                    'retCode': 0,
                    'retMsg': 'Demo trading stop removed',
                    'result': {}
                }
            else:
                ws_logger.log(f"💰 LIVE: Usuwanie Trading Stop {symbol}")
                response = self.bot.bybit_client.set_trading_stop(**trading_stop_params)
            
            if response.get('retCode') == 0:
                ws_logger.log(f"✅ Trading Stop usunięty dla {symbol}", 'success')
                return True
            else:
                error_msg = response.get('retMsg', 'Unknown error')
                ws_logger.log(f"❌ Błąd usuwania Trading Stop dla {symbol}: {error_msg}", 'error')
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd cancel_trading_stop dla {symbol}: {e}", 'error')
            return False
    
    def cancel_order(self, symbol, order_id):
        """Anuluj zlecenie"""
        try:
            if not self.bot.bybit_client:
                return False
            
            if self.bot.use_demo_account:
                ws_logger.log(f"🎮 DEMO: Symulowanie anulowania {order_id}")
                return True
            
            cancel_params = {
                'category': "linear",
                'symbol': symbol,
                'orderId': order_id
            }
            
            ws_logger.log(f"📤 Anulowanie zlecenia {order_id} dla {symbol}")
            response = self.bot.bybit_client.cancel_order(**cancel_params)
            
            if response.get('retCode') == 0:
                ws_logger.log(f"✅ Zlecenie {order_id} anulowane", 'success')
                return True
            else:
                error_msg = response.get('retMsg', 'Unknown error')
                ws_logger.log(f"⚠️ Anulowanie {order_id}: {error_msg}", 'warning')
                return True
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd cancel_order: {e}", 'error')
            return False
    
    def get_current_position_size(self, symbol):
        """Pobierz aktualną wielkość pozycji"""
        try:
            if not self.bot.bybit_client:
                ws_logger.log(f"❌ Brak klienta Bybit dla {symbol}", 'error')
                return 0
            
            if self.bot.use_demo_account:
                # Dla demo zwróć symulowaną wielkość
                position = self.active_positions.get(symbol)
                if position:
                    # Oblicz na podstawie entry price i parametrów handlowych
                    entry_price = position['entry_price']
                    amount_to_use = self.bot.default_amount
                    
                    if self.bot.use_percentage:
                        # Pobierz saldo i oblicz
                        balance_info = self.bot.get_wallet_balance()
                        if balance_info and balance_info.get('success'):
                            available = balance_info.get('totalAvailableBalance', 0)
                            amount_to_use = available * (self.bot.default_amount / 100.0)
                    
                    # Oblicz wielkość pozycji
                    position_value_usdt = amount_to_use * self.bot.default_leverage
                    qty = position_value_usdt / entry_price
                    
                    # Formatuj zgodnie z wymaganiami symbolu
                    symbol_info = self.bot.get_symbol_info(symbol)
                    if symbol_info:
                        qty_formatted = self.bot.format_quantity(qty, symbol_info)
                        return qty_formatted if qty_formatted else 0
                    
                    return round(qty, 6)
                return 0
            
            # Pobierz rzeczywistą pozycję z API
            try:
                positions_response = self.bot.bybit_client.get_positions(
                    category="linear",
                    symbol=symbol
                )
                
                if positions_response.get('retCode') == 0:
                    position_list = positions_response.get('result', {}).get('list', [])
                    
                    for pos in position_list:
                        if pos.get('symbol') == symbol:
                            size = float(pos.get('size', '0'))
                            if size > 0:
                                ws_logger.log(f"📊 Aktualna pozycja {symbol}: {size}")
                                return size
                    
                    ws_logger.log(f"⚠️ Brak aktywnej pozycji dla {symbol}", 'warning')
                    return 0
                else:
                    error_msg = positions_response.get('retMsg', 'Unknown error')
                    ws_logger.log(f"❌ Błąd pobierania pozycji {symbol}: {error_msg}", 'error')
                    return 0
                    
            except Exception as e:
                ws_logger.log(f"❌ Błąd API get_positions dla {symbol}: {e}", 'error')
                return 0
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd get_current_position_size dla {symbol}: {e}", 'error')
            return 0
    
    def get_current_price(self, symbol):
        """Pobierz aktualną cenę symbolu"""
        try:
            if not self.bot.bybit_client:
                return None
            
            if self.bot.use_demo_account:
                # W trybie demo symuluj cenę blisko entry price
                position = self.active_positions.get(symbol)
                if position:
                    entry_price = position['entry_price']
                    # Symuluj lekkie wahania (±2%)
                    import random
                    variation = random.uniform(-0.02, 0.02)
                    simulated_price = entry_price * (1 + variation)
                    return round(simulated_price, 8)
                return None
            
            # Pobierz rzeczywistą cenę z API
            try:
                ticker_response = self.bot.bybit_client.get_tickers(
                    category="linear",
                    symbol=symbol
                )
                
                if ticker_response.get('retCode') == 0:
                    ticker_list = ticker_response.get('result', {}).get('list', [])
                    
                    if ticker_list:
                        ticker = ticker_list[0]
                        last_price = float(ticker.get('lastPrice', '0'))
                        return last_price
                    
                return None
                
            except Exception as e:
                ws_logger.log(f"❌ Błąd API get_tickers dla {symbol}: {e}", 'error')
                return None
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd get_current_price dla {symbol}: {e}", 'error')
            return None
    
    def check_target_reached_by_price(self, symbol):
        """Sprawdź czy targety zostały osiągnięte na podstawie aktualnej ceny"""
        try:
            if symbol not in self.active_positions:
                return False
            
            position = self.active_positions[symbol]
            targets = position.get('targets', {})
            filled_targets = position.get('filled_targets', set())
            position_type = position['position_type'].lower()
            entry_price = position['entry_price']
            
            if not targets:
                return False
            
            # Pobierz aktualną cenę
            current_price = self.get_current_price(symbol)
            if not current_price:
                ws_logger.log(f"⚠️ Nie można pobrać aktualnej ceny dla {symbol}", 'warning')
                return False
            
            # Aktualizuj informacje o sprawdzeniu ceny
            position['last_price_check'] = current_price
            position['target_check_count'] += 1
            
            ws_logger.log(f"💹 Sprawdzanie targetów dla {symbol}:")
            ws_logger.log(f"   📊 Pozycja: {position_type.upper()}")
            ws_logger.log(f"   💰 Entry: {entry_price}")
            ws_logger.log(f"   💹 Aktualna cena: {current_price}")
            ws_logger.log(f"   🎯 Sprawdzenie #{position['target_check_count']}")
            
            newly_filled = []
            
            # Sprawdź każdy target
            for target_num, target_price in sorted(targets.items()):
                if target_num in filled_targets:
                    continue  # Ten target już osiągnięty
                
                # Sprawdź czy target został osiągnięty na podstawie typu pozycji
                target_reached = False
                
                if position_type == "long":
                    # Dla pozycji LONG: target osiągnięty gdy cena >= target_price
                    if current_price >= target_price:
                        target_reached = True
                        ws_logger.log(f"🎯 LONG TP{target_num} OSIĄGNIĘTY! Cena {current_price} >= Target {target_price}", 'success')
                elif position_type == "short":
                    # Dla pozycji SHORT: target osiągnięty gdy cena <= target_price
                    if current_price <= target_price:
                        target_reached = True
                        ws_logger.log(f"🎯 SHORT TP{target_num} OSIĄGNIĘTY! Cena {current_price} <= Target {target_price}", 'success')
                
                if target_reached:
                    filled_targets.add(target_num)
                    newly_filled.append(target_num)
                    ws_logger.log(f"✅ Target {target_num} dodany do osiągniętych dla {symbol}", 'success')
                else:
                    if position_type == "long":
                        distance = ((target_price - current_price) / current_price) * 100
                        ws_logger.log(f"⏳ TP{target_num}: Potrzeba +{distance:.2f}% do {target_price}")
                    else:
                        distance = ((current_price - target_price) / current_price) * 100
                        ws_logger.log(f"⏳ TP{target_num}: Potrzeba -{distance:.2f}% do {target_price}")
            
            # Jeśli osiągnięto nowe targety
            if newly_filled:
                ws_logger.log(f"🎉 NOWE TARGETY OSIĄGNIĘTE dla {symbol}: {newly_filled}", 'success')
                
                # Emit position update via Socket.IO
                socketio.emit('message', {
                    'type': 'position',
                    'action': 'targets_hit',
                    'symbol': symbol,
                    'targets': newly_filled,
                    'current_price': current_price
                })
                
                # Sprawdź czy osiągnięto pierwszy target i czy trzeba przesunąć SL do breakeven
                if 1 in newly_filled and not position['sl_moved_to_breakeven'] and self.bot.auto_breakeven:
                    ws_logger.log(f"💡 Pierwszy target osiągnięty dla {symbol} - rozpoczynam breakeven")
                    breakeven_success = self.move_sl_to_breakeven(symbol)
                    if breakeven_success:
                        ws_logger.log(f"🎉 BREAKEVEN AKTYWOWANY dla {symbol}!", 'success')
                    else:
                        ws_logger.log(f"❌ Błąd aktywacji breakeven dla {symbol}", 'error')
                
                return True
            
            return False
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd check_target_reached_by_price dla {symbol}: {e}", 'error')
            return False
    
    def check_filled_orders(self, symbol):
        """Sprawdź wypełnione zlecenia"""
        try:
            if symbol not in self.active_positions:
                return
            
            position = self.active_positions[symbol]
            
            # Sprawdź targety na podstawie aktualnej ceny
            price_check_result = self.check_target_reached_by_price(symbol)
            if price_check_result:
                ws_logger.log(f"✅ Nowe targety wykryte przez sprawdzenie ceny dla {symbol}", 'success')
            
            # Sprawdź TP orders (jako backup)
            for target_num, order_id in position['tp_orders'].items():
                if target_num not in position['filled_targets']:
                    if self.is_order_filled(symbol, order_id):
                        position['filled_targets'].add(target_num)
                        ws_logger.log(f"🎯 TP{target_num} osiągnięty dla {symbol} (przez order status)!", 'success')
                        
                        # Jeśli to pierwszy target, przenieś SL do breakeven
                        if target_num == 1 and not position['sl_moved_to_breakeven'] and self.bot.auto_breakeven:
                            ws_logger.log(f"💡 Pierwszy target przez zlecenie - aktywuję breakeven dla {symbol}")
                            self.move_sl_to_breakeven(symbol)
            
            # Sprawdź SL
            if position['sl_order_id']:
                if self.is_order_filled(symbol, position['sl_order_id']):
                    ws_logger.log(f"🛑 Stop Loss wykonany dla {symbol}")
                    self.remove_position(symbol)
                    
        except Exception as e:
            ws_logger.log(f"❌ Błąd check_filled_orders dla {symbol}: {e}", 'error')
    
    def is_order_filled(self, symbol, order_id):
        """Sprawdź czy zlecenie zostało wypełnione"""
        try:
            if not self.bot.bybit_client:
                return False
            
            if self.bot.use_demo_account:
                # Dla demo sprawdź cenę
                return self.simulate_order_fill_improved(symbol, order_id)
            
            # Sprawdź status zlecenia w live
            try:
                order_history = self.bot.bybit_client.get_order_history(
                    category="linear",
                    symbol=symbol,
                    orderId=order_id
                )
                
                if order_history.get('retCode') == 0:
                    orders = order_history.get('result', {}).get('list', [])
                    for order in orders:
                        if order.get('orderId') == order_id:
                            status = order.get('orderStatus')
                            if status in ['Filled', 'PartiallyFilled']:
                                ws_logger.log(f"✅ Zlecenie {order_id} wypełnione (status: {status})", 'success')
                                return True
                            else:
                                ws_logger.log(f"⏳ Zlecenie {order_id} status: {status}")
                                return False
                
                return False
                
            except Exception as e:
                ws_logger.log(f"❌ Błąd sprawdzania statusu zlecenia {order_id}: {e}", 'error')
                return False
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd is_order_filled: {e}", 'error')
            return False
    
    def simulate_order_fill_improved(self, symbol, order_id):
        """Ulepszona symulacja wypełnienia zlecenia dla demo"""
        try:
            if symbol not in self.active_positions:
                return False
            
            position = self.active_positions[symbol]
            targets = position.get('targets', {})
            current_price = self.get_current_price(symbol)
            
            if not current_price:
                return False
            
            # Sprawdź czy to zlecenie TP
            for target_num, tp_order_id in position['tp_orders'].items():
                if tp_order_id == order_id:
                    target_price = targets.get(target_num)
                    if target_price:
                        position_type = position['position_type'].lower()
                        
                        # Sprawdź czy target został osiągnięty
                        if position_type == "long" and current_price >= target_price:
                            ws_logger.log(f"🎮 DEMO: TP{target_num} symulowane wypełnienie @ {current_price}")
                            return True
                        elif position_type == "short" and current_price <= target_price:
                            ws_logger.log(f"🎮 DEMO: TP{target_num} symulowane wypełnienie @ {current_price}")
                            return True
            
            # Sprawdź czy to SL
            if position['sl_order_id'] == order_id and position.get('stop_loss'):
                sl_price = position['stop_loss']
                position_type = position['position_type'].lower()
                
                if position_type == "long" and current_price <= sl_price:
                    ws_logger.log(f"🎮 DEMO: SL symulowane wypełnienie @ {current_price}")
                    return True
                elif position_type == "short" and current_price >= sl_price:
                    ws_logger.log(f"🎮 DEMO: SL symulowane wypełnienie @ {current_price}")
                    return True
            
            return False
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd simulate_order_fill_improved: {e}", 'error')
            return False
    
    def remove_position(self, symbol):
        """Usuń pozycję z monitoringu"""
        try:
            if symbol in self.active_positions:
                del self.active_positions[symbol]
                ws_logger.log(f"✅ Pozycja {symbol} usunięta z monitoringu", 'success')
                
                # Emit position update via Socket.IO
                socketio.emit('message', {
                    'type': 'position',
                    'action': 'removed',
                    'symbol': symbol
                })
        except Exception as e:
            ws_logger.log(f"❌ Błąd remove_position: {e}", 'error')
    
    def start_monitoring(self):
        """Rozpocznij monitoring pozycji"""
        if not self.monitoring_active:
            self.monitoring_active = True
            self.monitor_thread = threading.Thread(target=self._monitor_positions, daemon=True)
            self.monitor_thread.start()
            ws_logger.log("✅ Monitoring pozycji rozpoczęty", 'success')
            
            # Emit status update
            socketio.emit('status_update', {'monitoring': True})
    
    def stop_monitoring(self):
        """Zatrzymaj monitoring pozycji"""
        self.monitoring_active = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=1)
        ws_logger.log("🛑 Monitoring pozycji zatrzymany")
        
        # Emit status update
        socketio.emit('status_update', {'monitoring': False})
    
    def _monitor_positions(self):
        """Wątek monitoringu pozycji"""
        ws_logger.log("🔄 Wątek monitoringu pozycji uruchomiony")
        
        while self.monitoring_active:
            try:
                active_symbols = list(self.active_positions.keys())
                
                if active_symbols:
                    ws_logger.log(f"👀 Monitoring {len(active_symbols)} pozycji: {', '.join(active_symbols)}")
                    
                    for symbol in active_symbols:
                        try:
                            self.check_filled_orders(symbol)
                            
                            # Dodatkowe logowanie dla debugowania
                            position = self.active_positions.get(symbol)
                            if position:
                                filled_count = len(position.get('filled_targets', set()))
                                total_targets = len(position.get('targets', {}))
                                breakeven_status = "✅" if position.get('sl_moved_to_breakeven') else "❌"
                                
                                ws_logger.log(f"📊 {symbol}: Targety {filled_count}/{total_targets}, Breakeven {breakeven_status}")
                                
                        except Exception as e:
                            ws_logger.log(f"❌ Błąd monitoringu {symbol}: {e}", 'error')
                            continue
                else:
                    ws_logger.log("💤 Brak pozycji do monitorowania")
                
                # Sprawdzaj co 15 sekund
                time.sleep(15)
                
            except Exception as e:
                ws_logger.log(f"❌ Błąd w głównej pętli monitoringu: {e}", 'error')
                time.sleep(60)  # Czekaj dłużej przy błędzie
        
        ws_logger.log("🛑 Wątek monitoringu pozycji zakończony")
    
    def get_positions_summary(self):
        """Pobierz podsumowanie pozycji"""
        summary = []
        for symbol, position in self.active_positions.items():
            filled_targets = len(position['filled_targets'])
            total_targets = len(position['targets'])
            
            # Dodatkowe informacje
            last_price = position.get('last_price_check', 'Nieznana')
            check_count = position.get('target_check_count', 0)
            
            summary.append({
                'symbol': symbol,
                'type': position['position_type'],
                'entry': position['entry_price'],
                'targets': f"{filled_targets}/{total_targets}",
                'sl_breakeven': position['sl_moved_to_breakeven'],
                'created': position['created_at'].strftime('%H:%M:%S'),
                'last_price': last_price,
                'checks': check_count
            })
        
        return summary


class TelegramTradingBot:
    def __init__(self):
        print("🚀 Inicjalizacja bota...")
        self.config = self.load_config()
        self.profile_manager = ProfileManager()
        self.position_manager = PositionManager(self)
        self.forwarder = TelegramForwarder(self)
        
        # Telegram
        self.telegram_token = self.config.get('Telegram', 'token', fallback='')
        self.telegram_chat_id = self.config.get('Telegram', 'chat_id', fallback='')
        
        # Bybit API
        self.bybit_api_key = self.config.get('Bybit', 'api_key', fallback='')
        self.bybit_api_secret = self.config.get('Bybit', 'api_secret', fallback='')
        self.bybit_subaccount = self.config.get('Bybit', 'subaccount', fallback='')
        self.bybit_platform = self.config.get('Bybit', 'platform', fallback='bybitglobal')
        self.position_mode = self.config.get('Bybit', 'position_mode', fallback='one_way')
        
        # Ustawienia handlowe
        self.default_leverage = int(self.config.get('Trading', 'default_leverage', fallback='10'))
        self.default_amount = float(self.config.get('Trading', 'default_amount', fallback='100'))
        self.use_percentage = self.config.get('Trading', 'use_percentage', fallback='False').lower() == 'true'
        self.use_demo_account = self.config.get('Trading', 'use_demo_account', fallback='True').lower() == 'true'
        
        # Ustawienia handlowe z kontrolą ryzyka
        self.max_position_size = float(self.config.get('Trading', 'max_position_size', fallback='1000'))
        self.risk_percent = float(self.config.get('Trading', 'risk_percent', fallback='2'))
        
        # Ustawienia TP/SL
        self.auto_tp_sl = self.config.get('Trading', 'auto_tp_sl', fallback='True').lower() == 'true'
        self.auto_breakeven = self.config.get('Trading', 'auto_breakeven', fallback='True').lower() == 'true'
        
        # Telegram Bot settings - POPRAWIONE!
        self.auto_execute_signals = self.config.get('Trading', 'auto_execute_signals', fallback='False').lower() == 'true'
        
        # Inicjalizacja klientów
        self.bybit_client = None
        self.telegram_bot = None
        self.telegram_app = None
        self.telegram_thread = None
        
        # Stan
        self.last_signal = None
        self.telegram_running = False
        
        print("✅ Bot zainicjalizowany")
    
    # === METODY TELEGRAM BOT ===
    
    async def telegram_message_handler(self, update: Update, context: CallbackContext):
        """Obsługa wiadomości z Telegram"""
        try:
            if not update.message or not update.message.text:
                return
            
            message_text = update.message.text
            chat_id = str(update.message.chat_id)
            
            # Sprawdź czy wiadomość jest z dozwolonego chat_id
            if self.telegram_chat_id and chat_id != self.telegram_chat_id:
                ws_logger.log(f"🚫 Wiadomość z niedozwolonego chat_id: {chat_id}", 'warning')
                return
            
            ws_logger.log(f"📨 Otrzymano wiadomość z Telegram (Chat ID: {chat_id})")
            ws_logger.log(f"📝 Treść: {message_text[:100]}...")
            
            # Spróbuj sparsować jako sygnał handlowy
            signal = self.parse_trading_signal(message_text)
            
            if signal:
                ws_logger.log(f"✅ Rozpoznano sygnał: {signal['symbol']} {signal['position_type']}", 'success')
                
                # Automatyczne wykonanie jeśli włączone
                if self.auto_execute_signals:
                    try:
                        if not self.bybit_client:
                            await self.send_telegram_message(f"❌ Brak połączenia z Bybit API")
                            return
                        
                        # Wykonaj handel
                        result = self.execute_trade(signal)
                        await self.send_telegram_message(f"🤖 Auto-handel:\n{result}")
                        
                    except Exception as e:
                        error_msg = f"❌ Błąd auto-handlu: {str(e)}"
                        ws_logger.log(error_msg, 'error')
                        await self.send_telegram_message(error_msg)
                else:
                    # Tylko powiadomienie o rozpoznaniu sygnału
                    await self.send_telegram_message(
                        f"✅ Sygnał rozpoznany:\n"
                        f"📊 {signal['symbol']} {signal['position_type'].upper()}\n"
                        f"💰 Wejście: {signal['entry_price']}\n"
                        f"🎯 Targety: {len(signal['targets'])}\n"
                        f"🛑 SL: {signal['stop_loss'] or 'Brak'}\n\n"
                        f"⚠️ Auto-handel wyłączony - wykonaj ręcznie"
                    )
            else:
                ws_logger.log(f"ℹ️ Wiadomość nie jest sygnałem handlowym")
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd obsługi wiadomości Telegram: {e}", 'error')

    async def send_telegram_message(self, text):
        """Wyślij wiadomość przez Telegram"""
        try:
            if not self.telegram_bot or not self.telegram_chat_id:
                ws_logger.log("⚠️ Brak konfiguracji Telegram", 'warning')
                return False
            
            await self.telegram_bot.send_message(
                chat_id=self.telegram_chat_id,
                text=text,
                parse_mode='Markdown'
            )
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd wysyłania wiadomości: {e}", 'error')
            return False

    def start_telegram_bot(self):
        """Uruchom bota Telegram"""
        try:
            if not self.telegram_token:
                ws_logger.log("⚠️ Brak tokenu Telegram - bot nie zostanie uruchomiony", 'warning')
                return False
            
            if self.telegram_running:
                ws_logger.log("⚠️ Bot Telegram już działa", 'warning')
                return True
            
            ws_logger.log("🤖 Uruchamianie bota Telegram...")
            
            # Utworz aplikację Telegram
            self.telegram_app = Application.builder().token(self.telegram_token).build()
            
            # Dodaj handler wiadomości
            message_handler = MessageHandler(filters.TEXT & ~filters.COMMAND, self.telegram_message_handler)
            self.telegram_app.add_handler(message_handler)
            
            # Utwórz instancję bota dla forwarderu
            self.telegram_bot = Bot(self.telegram_token)
            
            # Uruchom w osobnym wątku
            self.telegram_thread = threading.Thread(
                target=self._run_telegram_bot,
                daemon=True
            )
            self.telegram_thread.start()
            
            self.telegram_running = True
            
            # Emit status update via Socket.IO
            socketio.emit('status_update', {'telegram_bot': True})
            
            ws_logger.log("✅ Bot Telegram uruchomiony", 'success')
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd uruchamiania bota Telegram: {e}", 'error')
            return False

    def _run_telegram_bot(self):
        """Uruchom bot w event loop"""
        try:
            # Utworz nowy event loop dla tego wątku
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            
            # Uruchom polling
            self.telegram_app.run_polling(
                poll_interval=1.0,
                timeout=10,
                drop_pending_updates=True
            )
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd w wątku Telegram: {e}", 'error')
            self.telegram_running = False
            # Emit status update
            socketio.emit('status_update', {'telegram_bot': False})

    def stop_telegram_bot(self):
        """Zatrzymaj bota Telegram"""
        try:
            if not self.telegram_running:
                return True
            
            ws_logger.log("🛑 Zatrzymywanie bota Telegram...")
            
            self.telegram_running = False
            
            if self.telegram_app:
                # Zatrzymaj aplikację
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                
                try:
                    # Stop the application properly
                    loop.run_until_complete(self.telegram_app.stop())
                    loop.run_until_complete(self.telegram_app.shutdown())
                except Exception as e:
                    ws_logger.log(f"⚠️ Błąd podczas zatrzymywania aplikacji: {e}", 'warning')
                finally:
                    loop.close()
            
            # Wait for thread to finish
            if self.telegram_thread and self.telegram_thread.is_alive():
                self.telegram_thread.join(timeout=5)
            
            self.telegram_bot = None
            self.telegram_app = None
            
            # Emit status update via Socket.IO
            socketio.emit('status_update', {'telegram_bot': False})
            
            ws_logger.log("✅ Bot Telegram zatrzymany", 'success')
            return True
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd zatrzymywania bota: {e}", 'error')
            return False

    def get_telegram_chat_id(self):
        """Automatyczne pobranie Chat ID"""
        try:
            if not self.telegram_token:
                return None
            
            # Pobierz updates
            url = f"https://api.telegram.org/bot{self.telegram_token}/getUpdates"
            response = requests.get(url, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('result'):
                    # Weź ostatni chat_id
                    last_update = data['result'][-1]
                    chat_id = last_update.get('message', {}).get('chat', {}).get('id')
                    
                    if chat_id:
                        ws_logger.log(f"📱 Znaleziono Chat ID: {chat_id}", 'success')
                        return str(chat_id)
            
            return None
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd pobierania Chat ID: {e}", 'error')
            return None
    
    # === METODY KONFIGURACJI ===
        
    def load_config(self):
        """Ładowanie konfiguracji z pliku"""
        config = configparser.ConfigParser()
        
        if os.path.exists(CONFIG_FILE):
            try:
                config.read(CONFIG_FILE, encoding='utf-8')
                print("✅ Konfiguracja wczytana")
            except Exception as e:
                print(f"⚠️ Błąd wczytywania konfiguracji: {e}")
        else:
            print("📄 Tworzenie nowej konfiguracji...")
            config['Telegram'] = {
                'token': '',
                'chat_id': ''
            }
            config['Bybit'] = {
                'api_key': '',
                'api_secret': '',
                'subaccount': '',
                'platform': 'bybitglobal',
                'position_mode': 'one_way'
            }
            config['Trading'] = {
                'default_leverage': '10',
                'default_amount': '100',
                'use_percentage': 'False',
                'use_demo_account': 'True',
                'auto_tp_sl': 'True',
                'auto_breakeven': 'True',
                'auto_execute_signals': 'False',
                'max_position_size': '1000',
                'risk_percent': '2'
            }
            config['Forwarder'] = {
                'api_id': '',
                'api_hash': '',
                'phone_number': '',
                'target_chat_id': '',
                'forward_all_messages': 'False',
                'monitored_channels': '[]'
            }
            
            try:
                with open(CONFIG_FILE, 'w', encoding='utf-8') as configfile:
                    config.write(configfile)
                print("✅ Nowa konfiguracja utworzona")
            except Exception as e:
                print(f"❌ Błąd tworzenia konfiguracji: {e}")
        
        return config
    
    def save_config(self):
        """Zapisywanie konfiguracji do pliku - FIXED VERSION"""
        try:
            # Zapisz wartości do sekcji config
            self.config['Telegram']['token'] = self.telegram_token
            self.config['Telegram']['chat_id'] = self.telegram_chat_id
            self.config['Bybit']['api_key'] = self.bybit_api_key
            self.config['Bybit']['api_secret'] = self.bybit_api_secret
            self.config['Bybit']['subaccount'] = self.bybit_subaccount
            self.config['Bybit']['platform'] = self.bybit_platform
            self.config['Bybit']['position_mode'] = self.position_mode
            self.config['Trading']['default_leverage'] = str(self.default_leverage)
            self.config['Trading']['default_amount'] = str(self.default_amount)
            self.config['Trading']['use_percentage'] = str(self.use_percentage)
            self.config['Trading']['use_demo_account'] = str(self.use_demo_account)
            self.config['Trading']['auto_tp_sl'] = str(self.auto_tp_sl)
            self.config['Trading']['auto_breakeven'] = str(self.auto_breakeven)
            self.config['Trading']['auto_execute_signals'] = str(self.auto_execute_signals)
            self.config['Trading']['max_position_size'] = str(self.max_position_size)
            self.config['Trading']['risk_percent'] = str(self.risk_percent)
            
            # Zapisz do pliku
            with open(CONFIG_FILE, 'w', encoding='utf-8') as configfile:
                self.config.write(configfile)
            
            ws_logger.log("✅ Konfiguracja zapisana", 'success')
            return True
        except Exception as e:
            ws_logger.log(f"❌ Błąd zapisu konfiguracji: {e}", 'error')
            return False
    
    def save_current_as_profile(self, profile_name):
        """Zapisz aktualną konfigurację jako profil"""
        try:
            profile_data = {
                'telegram_token': self.telegram_token,
                'telegram_chat_id': self.telegram_chat_id,
                'bybit_api_key': self.bybit_api_key,
                'bybit_api_secret': self.bybit_api_secret,
                'bybit_subaccount': self.bybit_subaccount,
                'bybit_platform': self.bybit_platform,
                'position_mode': self.position_mode,
                'default_leverage': self.default_leverage,
                'default_amount': self.default_amount,
                'use_percentage': self.use_percentage,
                'use_demo_account': self.use_demo_account,
                'auto_tp_sl': self.auto_tp_sl,
                'auto_breakeven': self.auto_breakeven,
                'auto_execute_signals': self.auto_execute_signals,
                'max_position_size': self.max_position_size,
                'risk_percent': self.risk_percent
            }
            
            return self.profile_manager.save_profile(profile_name, profile_data)
        except Exception as e:
            ws_logger.log(f"❌ Błąd zapisu profilu: {e}", 'error')
            return False
    
    def load_profile(self, profile_name):
        """Wczytaj profil"""
        try:
            profile_data = self.profile_manager.load_profile(profile_name)
            if not profile_data:
                return False
            
            self.telegram_token = profile_data.get('telegram_token', '')
            self.telegram_chat_id = profile_data.get('telegram_chat_id', '')
            self.bybit_api_key = profile_data.get('bybit_api_key', '')
            self.bybit_api_secret = profile_data.get('bybit_api_secret', '')
            self.bybit_subaccount = profile_data.get('bybit_subaccount', '')
            self.bybit_platform = profile_data.get('bybit_platform', 'bybitglobal')
            self.position_mode = profile_data.get('position_mode', 'one_way')
            self.default_leverage = profile_data.get('default_leverage', 10)
            self.default_amount = profile_data.get('default_amount', 100)
            self.use_percentage = profile_data.get('use_percentage', False)
            self.use_demo_account = profile_data.get('use_demo_account', True)
            self.auto_tp_sl = profile_data.get('auto_tp_sl', True)
            self.auto_breakeven = profile_data.get('auto_breakeven', True)
            self.auto_execute_signals = profile_data.get('auto_execute_signals', False)
            self.max_position_size = profile_data.get('max_position_size', 1000)
            self.risk_percent = profile_data.get('risk_percent', 2)
            
            # Zresetuj klienta po wczytaniu profilu
            self.bybit_client = None
            
            return True
        except Exception as e:
            ws_logger.log(f"❌ Błąd wczytywania profilu: {e}", 'error')
            return False
    
    def test_api_keys_simple(self):
        """Prosty test kluczy API"""
        try:
            api_key = self.bybit_api_key.strip()
            api_secret = self.bybit_api_secret.strip()
            
            if not api_key or not api_secret:
                ws_logger.log("❌ Brak kluczy API", 'error')
                return False
            
            timestamp = str(int(time.time() * 1000))
            param_str = f"{timestamp}GET/v5/market/time"
            
            signature = hmac.new(
                api_secret.encode('utf-8'),
                param_str.encode('utf-8'),
                hashlib.sha256
            ).hexdigest()
            
            headers = {
                'X-BAPI-API-KEY': api_key,
                'X-BAPI-TIMESTAMP': timestamp,
                'X-BAPI-SIGN': signature
            }
            
            ws_logger.log("🧪 Wykonuję prosty test HTTP...")
            response = requests.get('https://api.bybit.com/v5/market/time', headers=headers, timeout=10)
            result = response.json()
            
            if result.get('retCode') == 0:
                ws_logger.log("✅ Prosty test HTTP zakończony sukcesem", 'success')
                return True
            else:
                ws_logger.log(f"❌ Prosty test HTTP nieudany: {result.get('retMsg', 'Nieznany błąd')}", 'error')
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Test HTTP nie powiódł się: {e}", 'error')
            return False
    
    def initialize_bybit_client(self):
        """Inicjalizacja klienta API Bybit - POPRAWIONA WERSJA"""
        try:
            ws_logger.log("🚀 Rozpoczynam inicjalizację klienta Bybit...")
            
            if not self.bybit_api_key or not self.bybit_api_secret:
                ws_logger.log("❌ Brak kluczy API Bybit", 'error')
                self.bybit_client = None
                return False
            
            clean_api_key = self.bybit_api_key.strip()
            clean_api_secret = self.bybit_api_secret.strip()
            
            ws_logger.log(f"🔧 Platforma: {self.bybit_platform}")
            ws_logger.log(f"🎮 Demo: {self.use_demo_account}")
            ws_logger.log(f"📍 Position Mode: {self.position_mode}")
            
            # Create HTTP client with correct parameters for pybit
            ws_logger.log("📡 Tworzę klienta HTTP...")
            
            # Determine client parameters based on platform and mode
            client_params = {
                'api_key': clean_api_key,
                'api_secret': clean_api_secret,
                'testnet': self.use_demo_account
            }
            
            # Add platform-specific parameters
            if self.bybit_platform == 'bybitglobal':
                # For bybitglobal, we need to use different approach
                if self.use_demo_account:
                    ws_logger.log("🎮 Używam Bybit Global Demo")
                    # For demo on global, use testnet=True
                    client_params['testnet'] = True
                else:
                    ws_logger.log("💰 Używam Bybit Global Live")
                    # For live on global, use testnet=False
                    client_params['testnet'] = False
            else:
                # For original bybit
                if self.use_demo_account:
                    ws_logger.log("🎮 Używam Bybit Original Testnet")
                    client_params['testnet'] = True
                else:
                    ws_logger.log("💰 Używam Bybit Original Mainnet")
                    client_params['testnet'] = False
            
            # Create the client
            self.bybit_client = HTTP(**client_params)
            
            # Test connection
            try:
                ws_logger.log("🧪 Test połączenia z Bybit...")
                server_time = self.bybit_client.get_server_time()
                
                if server_time.get('retCode') == 0:
                    ws_logger.log("✅ Połączenie z API Bybit nawiązane", 'success')
                    
                    # Test balance
                    balance_info = self.get_wallet_balance()
                    if balance_info and balance_info.get('success'):
                        balance = balance_info.get('totalAvailableBalance', 0)
                        ws_logger.log(f"💰 Saldo dostępne: {balance:.2f} USDT", 'success')
                    
                    return True
                else:
                    error_msg = server_time.get('retMsg', 'Nieznany błąd')
                    ws_logger.log(f"❌ Błąd połączenia: {error_msg}", 'error')
                    self.bybit_client = None
                    return False
                    
            except Exception as e:
                ws_logger.log(f"❌ Błąd testu połączenia: {e}", 'error')
                self.bybit_client = None
                return False
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd inicjalizacji klienta: {e}", 'error')
            self.bybit_client = None
            return False
    
    def get_subaccounts(self):
        """Pobierz listę subkont"""
        try:
            if not self.bybit_client:
                if not self.initialize_bybit_client():
                    return []
            
            response = self.bybit_client.get_sub_account_list()
            
            if response.get('retCode') == 0:
                subaccounts = response.get('result', {}).get('subMembers', [])
                ws_logger.log(f"✅ Pobrano {len(subaccounts)} subkont", 'success')
                return subaccounts
            else:
                ws_logger.log(f"❌ Błąd pobierania subkont: {response.get('retMsg', 'Nieznany błąd')}", 'error')
                return []
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd get_subaccounts: {e}", 'error')
            return []
    
    def get_wallet_balance(self):
        """Pobiera saldo z Bybit"""
        try:
            if not self.bybit_client:
                ws_logger.log("❌ Brak klienta Bybit", 'error')
                return None
            
            ws_logger.log("💰 Pobieranie salda...")
            
            # Pobierz saldo
            if self.bybit_subaccount:
                # Saldo subkonta wymaga innych parametrów
                balance_response = self.bybit_client.get_wallet_balance(
                    accountType="UNIFIED",
                    memberId=self.bybit_subaccount
                )
            else:
                balance_response = self.bybit_client.get_wallet_balance(
                    accountType="UNIFIED"
                )
            
            if balance_response.get('retCode') == 0:
                balance_list = balance_response.get('result', {}).get('list', [])
                
                if balance_list:
                    account = balance_list[0]
                    total_margin_balance = float(account.get('totalMarginBalance', '0'))
                    total_wallet_balance = float(account.get('totalWalletBalance', '0'))
                    total_available_balance = float(account.get('totalAvailableBalance', '0'))
                    account_type = account.get('accountType', 'UNIFIED')
                    
                    ws_logger.log(f"✅ Saldo pobrane pomyślnie", 'success')
                    ws_logger.log(f"💵 Dostępne: {total_available_balance:.2f} USDT")
                    ws_logger.log(f"💰 Portfel: {total_wallet_balance:.2f} USDT")
                    ws_logger.log(f"📊 Margin: {total_margin_balance:.2f} USDT")
                    
                    # Emit balance update via Socket.IO
                    socketio.emit('message', {
                        'type': 'balance',
                        'balance': {
                            'totalMarginBalance': total_margin_balance,
                            'totalWalletBalance': total_wallet_balance,
                            'totalAvailableBalance': total_available_balance,
                            'accountType': account_type
                        }
                    })
                    
                    return {
                        'success': True,
                        'totalMarginBalance': total_margin_balance,
                        'totalWalletBalance': total_wallet_balance,
                        'totalAvailableBalance': total_available_balance,
                        'accountType': account_type
                    }
                else:
                    ws_logger.log("⚠️ Brak danych o saldzie", 'warning')
                    return None
            else:
                error_msg = balance_response.get('retMsg', 'Nieznany błąd')
                ws_logger.log(f"❌ Błąd pobierania salda: {error_msg}", 'error')
                return None
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd get_wallet_balance: {e}", 'error')
            return None
    
    def get_symbol_info(self, symbol):
        """Pobierz informacje o symbolu"""
        try:
            if not self.bybit_client:
                return None
            
            instruments_response = self.bybit_client.get_instruments_info(
                category="linear",
                symbol=symbol
            )
            
            if instruments_response.get('retCode') == 0:
                instruments = instruments_response.get('result', {}).get('list', [])
                if instruments:
                    return instruments[0]
            
            return None
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd get_symbol_info: {e}", 'error')
            return None
    
    def format_quantity(self, qty, symbol_info):
        """Formatuj wielkość pozycji zgodnie z wymaganiami symbolu"""
        try:
            if not symbol_info:
                return None
            
            qty_filter = symbol_info.get('lotSizeFilter', {})
            qty_step = float(qty_filter.get('qtyStep', '0.001'))
            min_qty = float(qty_filter.get('minOrderQty', '0'))
            max_qty = float(qty_filter.get('maxOrderQty', '0'))
            
            # Zaokrąglij do wielokrotności qty_step
            if qty_step > 0:
                qty = round(qty / qty_step) * qty_step
            
            # Sprawdź limity
            if min_qty > 0 and qty < min_qty:
                qty = min_qty
            if max_qty > 0 and qty > max_qty:
                qty = max_qty
            
            # Określ precyzję
            if qty_step < 1:
                precision = len(str(qty_step).split('.')[-1])
            else:
                precision = 0
            
            return round(qty, precision)
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd format_quantity: {e}", 'error')
            return None
    
    def get_position_idx(self, position_type):
        """Get position index based on position mode"""
        if self.position_mode == 'hedge':
            return 1 if position_type.lower() == 'long' else 2
        else:  # one_way
            return 0
    
    def parse_trading_signal(self, text):
        """Rozpoznaj i sparsuj sygnał handlowy"""
        try:
            ws_logger.log("🔍 Analizuję tekst w poszukiwaniu sygnału...", 'info')
            
            # Usuń emoji, które mogą przeszkadzać
            text_clean = re.sub(r'[^\w\s\-\.\:,/@#]', ' ', text)
            text_clean = ' '.join(text_clean.split())
            
            # Wzorce regex
            symbol_pattern = r'#?([A-Z0-9]+USDT?)\b'
            position_pattern = r'\b(LONG|SHORT|Long|Short|long|short)\b'
            entry_pattern = r'(?:Entry|entry|Wejście|ENTRY|Zone|zone|ZONE)[\s:]*([0-9]+\.?[0-9]*(?:\s*-\s*[0-9]+\.?[0-9]*)?)'
            target_pattern = r'(?:Target|target|TARGET|TP|tp|Cel|cel|CEL)[\s#]*(\d+)[\s:]*([0-9]+\.?[0-9]*)'
            sl_pattern = r'(?:Stop[\s-]?Loss|stop[\s-]?loss|SL|sl|STOP[\s-]?LOSS|Stop|stop|STOP)[\s:]*([0-9]+\.?[0-9]*)'
            
            # Znajdź elementy
            symbol_match = re.search(symbol_pattern, text_clean)
            position_match = re.search(position_pattern, text_clean)
            entry_match = re.search(entry_pattern, text_clean)
            target_matches = re.findall(target_pattern, text_clean)
            sl_match = re.search(sl_pattern, text_clean)
            
            # Logowanie znalezionych elementów
            ws_logger.log(f"📊 Symbol: {symbol_match.group(1) if symbol_match else 'Nie znaleziono'}")
            ws_logger.log(f"📈 Pozycja: {position_match.group(1) if position_match else 'Nie znaleziono'}")
            ws_logger.log(f"💰 Entry: {entry_match.group(1) if entry_match else 'Nie znaleziono'}")
            ws_logger.log(f"🎯 Targety: {len(target_matches)} znalezionych")
            ws_logger.log(f"🛑 Stop Loss: {sl_match.group(1) if sl_match else 'Nie znaleziono'}")
            
            # Sprawdź czy mamy minimum wymaganych danych
            if not symbol_match or not position_match or not entry_match:
                ws_logger.log("❌ Brak wymaganych elementów sygnału", 'error')
                return None
            
            # Przygotuj dane sygnału
            symbol = symbol_match.group(1).upper()
            if not symbol.endswith('USDT'):
                symbol += 'USDT'
            
            position_type = position_match.group(1).lower()
            
            # Parsuj cenę wejścia
            entry_str = entry_match.group(1)
            if '-' in entry_str:
                # Zakres cen - weź średnią
                prices = [float(p.strip()) for p in entry_str.split('-')]
                entry_price = sum(prices) / len(prices)
                ws_logger.log(f"📊 Zakres entry {prices[0]} - {prices[1]}, używam średniej: {entry_price}")
            else:
                entry_price = float(entry_str)
            
            # Parsuj targety
            targets = {}
            for target_num, target_price in target_matches:
                targets[int(target_num)] = float(target_price)
            
            # Parsuj stop loss
            stop_loss = float(sl_match.group(1)) if sl_match else None
            
            # Walidacja podstawowa
            if entry_price <= 0:
                ws_logger.log("❌ Nieprawidłowa cena wejścia", 'error')
                return None
            
            # Utwórz obiekt sygnału
            signal = {
                'symbol': symbol,
                'position_type': position_type,
                'entry_price': entry_price,
                'targets': targets,
                'stop_loss': stop_loss
            }
            
            ws_logger.log("✅ Sygnał rozpoznany pomyślnie!", 'success')
            ws_logger.log(f"📋 {json.dumps(signal, indent=2)}")
            
            return signal
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd parsowania sygnału: {e}", 'error')
            return None
    
    def analyze_trading_signal(self, signal):
        """Analizuj sygnał handlowy"""
        try:
            analysis = []
            
            # Analiza podstawowa
            analysis.append(f"\n📊 ANALIZA SYGNAŁU:")
            analysis.append(f"{'=' * 40}")
            
            # Ryzyko/Zysk jeśli jest SL
            if signal['stop_loss']:
                entry = signal['entry_price']
                sl = signal['stop_loss']
                
                if signal['position_type'] == 'long':
                    risk_percent = ((entry - sl) / entry) * 100
                    analysis.append(f"📉 Ryzyko (do SL): {risk_percent:.2f}%")
                    
                    for target_num, target_price in sorted(signal['targets'].items()):
                        reward_percent = ((target_price - entry) / entry) * 100
                        rr_ratio = reward_percent / risk_percent if risk_percent > 0 else 0
                        analysis.append(f"🎯 Target {target_num}: +{reward_percent:.2f}% (R:R = 1:{rr_ratio:.1f})")
                else:  # short
                    risk_percent = ((sl - entry) / entry) * 100
                    analysis.append(f"📉 Ryzyko (do SL): {risk_percent:.2f}%")
                    
                    for target_num, target_price in sorted(signal['targets'].items()):
                        reward_percent = ((entry - target_price) / entry) * 100
                        rr_ratio = reward_percent / risk_percent if risk_percent > 0 else 0
                        analysis.append(f"🎯 Target {target_num}: +{reward_percent:.2f}% (R:R = 1:{rr_ratio:.1f})")
            else:
                # Bez SL - tylko procenty do targetów
                entry = signal['entry_price']
                
                for target_num, target_price in sorted(signal['targets'].items()):
                    if signal['position_type'] == 'long':
                        reward_percent = ((target_price - entry) / entry) * 100
                        analysis.append(f"🎯 Target {target_num}: +{reward_percent:.2f}%")
                    else:
                        reward_percent = ((entry - target_price) / entry) * 100
                        analysis.append(f"🎯 Target {target_num}: +{reward_percent:.2f}%")
            
            # Informacje o zarządzaniu pozycją
            analysis.append(f"\n💡 ZARZĄDZANIE POZYCJĄ:")
            analysis.append(f"• Wielkość pozycji: Zgodnie z ustawieniami")
            if self.auto_tp_sl:
                analysis.append(f"• TP/SL: Automatyczne ustawianie ✅")
            if self.auto_breakeven:
                analysis.append(f"• Breakeven: Po osiągnięciu TP1 ✅")
            
            return '\n'.join(analysis)
            
        except Exception as e:
            ws_logger.log(f"❌ Błąd analizy sygnału: {e}", 'error')
            return "❌ Błąd analizy sygnału"
    
    def execute_trade(self, signal):
        """Wykonaj transakcję na podstawie sygnału"""
        try:
            if not self.bybit_client:
                if not self.initialize_bybit_client():
                    return "❌ Błąd inicjalizacji klienta Bybit"
            
            symbol = signal['symbol']
            side = "Buy" if signal['position_type'] == "long" else "Sell"
            entry_price = signal['entry_price']
            
            ws_logger.log(f"🚀 Wykonuję handel: {symbol} {side}", 'info')
            
            # Pobierz informacje o symbolu
            symbol_info = self.get_symbol_info(symbol)
            if not symbol_info:
                return f"❌ Nie można pobrać informacji o symbolu {symbol}"
            
            # Pobierz saldo
            balance_info = self.get_wallet_balance()
            if not balance_info or not balance_info.get('success'):
                return "❌ Nie można pobrać salda"
            
            available_balance = balance_info.get('totalAvailableBalance', 0)
            
            if available_balance <= 0:
                return f"❌ Brak dostępnego salda (dostępne: {available_balance} USDT)"
            
            # Oblicz wielkość pozycji
            amount_to_use = self.default_amount
            
            if self.use_percentage:
                amount_to_use = available_balance * (self.default_amount / 100.0)
                ws_logger.log(f"📊 Używam {self.default_amount}% z {available_balance:.2f} USDT = {amount_to_use:.2f} USDT")
            else:
                amount_to_use = min(self.default_amount, available_balance)
                ws_logger.log(f"💵 Używam stałej kwoty: {amount_to_use:.2f} USDT")
            
            # Kontrola maksymalnej wielkości pozycji
            position_value_usdt = amount_to_use * self.default_leverage
            if position_value_usdt > self.max_position_size:
                position_value_usdt = self.max_position_size
                amount_to_use = position_value_usdt / self.default_leverage
                ws_logger.log(f"⚠️ Ograniczenie do max pozycji: {self.max_position_size} USDT")
            
            # Oblicz ilość
            qty = position_value_usdt / entry_price
            
            # Sformatuj ilość zgodnie z wymaganiami
            qty_formatted = self.format_quantity(qty, symbol_info)
            if not qty_formatted or qty_formatted <= 0:
                return f"❌ Nieprawidłowa wielkość pozycji: {qty}"
            
            ws_logger.log(f"📊 Obliczenia pozycji:")
            ws_logger.log(f"   💰 Marża: {amount_to_use:.2f} USDT")
            ws_logger.log(f"   ⚔️ Dźwignia: {self.default_leverage}x")
            ws_logger.log(f"   📈 Wartość pozycji: {position_value_usdt:.2f} USDT")
            ws_logger.log(f"   📊 Ilość: {qty_formatted} {symbol}")
            
            # Ustaw dźwignię
            try:
                ws_logger.log(f"⚔️ Ustawiam dźwignię {self.default_leverage}x...")
                leverage_response = self.bybit_client.set_leverage(
                    category="linear",
                    symbol=symbol,
                    buyLeverage=str(self.default_leverage),
                    sellLeverage=str(self.default_leverage)
                )
                
                if leverage_response.get('retCode') == 0:
                    ws_logger.log(f"✅ Dźwignia ustawiona: {self.default_leverage}x", 'success')
                else:
                    ws_logger.log(f"⚠️ Błąd ustawiania dźwigni: {leverage_response.get('retMsg', 'Nieznany błąd')}", 'warning')
                    
            except Exception as e:
                ws_logger.log(f"⚠️ Błąd ustawiania dźwigni: {e}", 'warning')
            
            # Utwórz zlecenie
            order_params = {
                'category': "linear",
                'symbol': symbol,
                'side': side,
                'orderType': "Market",
                'qty': str(qty_formatted),
                'positionIdx': self.get_position_idx(signal['position_type'])
            }
            
            ws_logger.log(f"📤 Wysyłam zlecenie: {order_params}")
            
            if self.use_demo_account:
                ws_logger.log("🎮 TRYB DEMO - symulacja zlecenia", 'info')
                order_response = {
                    'retCode': 0,
                    'retMsg': 'Demo order simulated',
                    'result': {
                        'orderId': f'DEMO_{symbol}_{int(time.time())}',
                        'orderLinkId': f'demo_{int(time.time())}'
                    }
                }
            else:
                ws_logger.log("💰 TRYB LIVE - prawdziwe zlecenie!", 'warning')
                order_response = self.bybit_client.place_order(**order_params)
            
            if order_response.get('retCode') == 0:
                order_id = order_response.get('result', {}).get('orderId', 'Unknown')
                ws_logger.log(f"✅ Zlecenie wykonane! Order ID: {order_id}", 'success')
                
                # Dodaj pozycję do monitoringu jeśli auto TP/SL włączone
                if self.auto_tp_sl or self.auto_breakeven:
                    ws_logger.log(f"🎯 Dodaję pozycję do monitoringu TP/SL...")
                    self.position_manager.add_position(symbol, signal, order_id)
                    
                    # Start monitoring jeśli nie jest aktywny
                    if not self.position_manager.monitoring_active:
                        self.position_manager.start_monitoring()
                
                result = f"""✅ HANDEL WYKONANY!
{'=' * 40}
📊 Symbol: {symbol}
📈 Typ: {signal['position_type'].upper()}
💰 Cena wejścia: {entry_price}
📊 Ilość: {qty_formatted}
💵 Wartość pozycji: {position_value_usdt:.2f} USDT
⚔️ Dźwignia: {self.default_leverage}x
🎮 Tryb: {'DEMO' if self.use_demo_account else 'LIVE'}
🆔 Order ID: {order_id}
{'=' * 40}"""
                
                if self.auto_tp_sl:
                    result += f"\n🎯 Auto TP/SL: Aktywne (ustawianie za 2 sekundy...)"
                if self.auto_breakeven:
                    result += f"\n💡 Auto Breakeven: Aktywne (po osiągnięciu TP1)"
                
                return result
                
            else:
                error_msg = order_response.get('retMsg', 'Nieznany błąd')
                return f"❌ Błąd wykonania zlecenia: {error_msg}"
                
        except Exception as e:
            ws_logger.log(f"❌ Błąd execute_trade: {e}", 'error')
            return f"❌ Błąd wykonania handlu: {str(e)}"


# === CONSOLE MANAGER ===
class ConsoleManager:
    """Manager dla interaktywnej konsoli i przekierowań"""
    
    def __init__(self, bot):
        self.bot = bot
        self.redirect_active = False
        self.original_stdout = sys.stdout
        self.original_stderr = sys.stderr
        self.buffer = io.StringIO()
        
        # Telethon console client
        self.telethon_client = None
        self.telethon_connected = False
    
    def start_redirect(self):
        """Start console output redirection"""
        if not self.redirect_active:
            self.redirect_active = True
            sys.stdout = self.buffer
            sys.stderr = self.buffer
            ws_logger.log("🟢 Console redirection started", 'success')
    
    def stop_redirect(self):
        """Stop console output redirection"""
        if self.redirect_active:
            self.redirect_active = False
            sys.stdout = self.original_stdout
            sys.stderr = self.original_stderr
            ws_logger.log("🔴 Console redirection stopped", 'warning')
    
    def get_output(self):
        """Get and clear buffered output"""
        if self.redirect_active:
            output = self.buffer.getvalue()
            self.buffer.truncate(0)
            self.buffer.seek(0)
            return output
        return ""
    
    async def execute_command(self, command):
        """Execute console command"""
        try:
            cmd_parts = command.strip().split()
            if not cmd_parts:
                return "No command entered"
            
            cmd = cmd_parts[0].lower()
            args = cmd_parts[1:] if len(cmd_parts) > 1 else []
            
            # Forwarder commands
            if cmd == 'forwarder.status':
                return self._forwarder_status()
            elif cmd == 'forwarder.start':
                return self._forwarder_start()
            elif cmd == 'forwarder.stop':
                return self._forwarder_stop()
            elif cmd == 'forwarder.channels':
                return self._forwarder_channels()
            
            # Bot commands
            elif cmd == 'bot.balance':
                return self._bot_balance()
            elif cmd == 'bot.positions':
                return self._bot_positions()
            elif cmd == 'bot.test_api':
                return self._bot_test_api()
            
            # Telethon commands
            elif cmd == 'telethon.connect':
                return await self._telethon_connect()
            elif cmd == 'telethon.disconnect':
                return await self._telethon_disconnect()
            elif cmd == 'telethon.dialogs':
                limit = int(args[0]) if args else 20
                return await self._telethon_dialogs(limit)
            elif cmd == 'telethon.channel_info':
                if not args:
                    return "❌ Usage: telethon.channel_info <channel_id_or_username>"
                return await self._telethon_channel_info(args[0])
            elif cmd == 'telethon.messages':
                if not args:
                    return "❌ Usage: telethon.messages <channel_id> [limit]"
                channel_id = args[0]
                limit = int(args[1]) if len(args) > 1 else 10
                return await self._telethon_messages(channel_id, limit)
            elif cmd == 'telethon.send':
                if len(args) < 2:
                    return "❌ Usage: telethon.send <chat_id> <message>"
                chat_id = args[0]
                message = ' '.join(args[1:])
                return await self._telethon_send(chat_id, message)
            elif cmd == 'telethon.session_info':
                return await self._telethon_session_info()
            
            # System commands
            elif cmd == 'clear':
                return "clear_console"  # Special signal for frontend
            elif cmd == 'help':
                return self._show_help()
            else:
                return f"❌ Unknown command: {cmd}"
                
        except Exception as e:
            return f"❌ Command error: {str(e)}"
    
    def _forwarder_status(self):
        """Get forwarder status"""
        status = "🟢 Running" if self.bot.forwarder.forwarder_running else "🔴 Stopped"
        channels = len(self.bot.forwarder.monitored_channels)
        return f"Forwarder Status: {status}\nMonitored channels: {channels}"
    
    def _forwarder_start(self):
        """Start forwarder"""
        if self.bot.forwarder.start_forwarder():
            return "✅ Forwarder started successfully"
        return "❌ Failed to start forwarder"
    
    def _forwarder_stop(self):
        """Stop forwarder"""
        if self.bot.forwarder.stop_forwarder():
            return "✅ Forwarder stopped"
        return "❌ Failed to stop forwarder"
    
    def _forwarder_channels(self):
        """List monitored channels"""
        channels = self.bot.forwarder.monitored_channels
        if not channels:
            return "No channels monitored"
        
        result = "Monitored channels:\n"
        for i, ch in enumerate(channels, 1):
            result += f"{i}. {ch['name']} (ID: {ch['id']})\n"
        return result
    
    def _bot_balance(self):
        """Get bot balance"""
        balance = self.bot.get_wallet_balance()
        if balance and balance.get('success'):
            return f"💰 Balance: {balance['totalAvailableBalance']:.2f} USDT"
        return "❌ Failed to get balance"
    
    def _bot_positions(self):
        """Get active positions"""
        positions = self.bot.position_manager.get_positions_summary()
        if not positions:
            return "No active positions"
        
        result = "Active positions:\n"
        for pos in positions:
            result += f"• {pos['symbol']} {pos['type']} @ {pos['entry']} (Targets: {pos['targets']})\n"
        return result
    
    def _bot_test_api(self):
        """Test API connection"""
        if self.bot.test_api_keys_simple():
            return "✅ API connection successful"
        return "❌ API connection failed"
    
    async def _telethon_connect(self):
        """Connect Telethon client"""
        try:
            if not self.bot.forwarder.api_id or not self.bot.forwarder.api_hash:
                return "❌ Telethon API credentials not configured"
            
            if not self.bot.forwarder.initialize_telethon_client():
                return "❌ Failed to initialize Telethon client"
            
            # Connect and authenticate
            success = await self.bot.forwarder.connect_and_get_channels()
            if success:
                self.telethon_connected = True
                return "✅ Telethon connected successfully"
            else:
                return "❌ Failed to connect Telethon"
                
        except Exception as e:
            return f"❌ Telethon connection error: {str(e)}"
    
    async def _telethon_disconnect(self):
        """Disconnect Telethon client"""
        try:
            if self.bot.forwarder.telethon_client:
                await self.bot.forwarder.telethon_client.disconnect()
                self.telethon_connected = False
                return "✅ Telethon disconnected"
            return "❌ Telethon not connected"
        except Exception as e:
            return f"❌ Disconnect error: {str(e)}"
    
    async def _telethon_dialogs(self, limit=20):
        """List Telethon dialogs"""
        try:
            if not self.bot.forwarder.telethon_client or not self.bot.forwarder.telethon_client.is_connected():
                return "❌ Telethon not connected"
            
            dialogs = []
            async for dialog in self.bot.forwarder.telethon_client.iter_dialogs(limit=limit):
                dialog_type = "Channel" if dialog.is_channel else ("Group" if dialog.is_group else "User")
                username = f"@{dialog.entity.username}" if hasattr(dialog.entity, 'username') and dialog.entity.username else "No username"
                unread = dialog.unread_count
                
                dialogs.append({
                    'name': dialog.name,
                    'type': dialog_type,
                    'id': dialog.id,
                    'username': username,
                    'unread': unread
                })
            
            return {
                'count': len(dialogs),
                'dialogs': dialogs
            }
            
        except Exception as e:
            return f"❌ Error listing dialogs: {str(e)}"
    
    async def _telethon_channel_info(self, channel_id):
        """Get channel info"""
        try:
            if not self.bot.forwarder.telethon_client or not self.bot.forwarder.telethon_client.is_connected():
                return "❌ Telethon not connected"
            
            # Try to parse as int (for ID) or use as username
            try:
                entity = await self.bot.forwarder.telethon_client.get_entity(int(channel_id))
            except ValueError:
                entity = await self.bot.forwarder.telethon_client.get_entity(channel_id)
            
            info = f"📺 Channel Info:\n"
            info += f"Name: {getattr(entity, 'title', 'Unknown')}\n"
            info += f"ID: {entity.id}\n"
            info += f"Username: @{entity.username if hasattr(entity, 'username') and entity.username else 'None'}\n"
            info += f"Participants: {getattr(entity, 'participants_count', 'Unknown')}\n"
            
            return info
            
        except Exception as e:
            return f"❌ Error getting channel info: {str(e)}"
    
    async def _telethon_messages(self, channel_id, limit=10):
        """Get messages from channel"""
        try:
            if not self.bot.forwarder.telethon_client or not self.bot.forwarder.telethon_client.is_connected():
                return "❌ Telethon not connected"
            
            # Get entity
            try:
                entity = await self.bot.forwarder.telethon_client.get_entity(int(channel_id))
            except ValueError:
                entity = await self.bot.forwarder.telethon_client.get_entity(channel_id)
            
            messages = []
            async for message in self.bot.forwarder.telethon_client.iter_messages(entity, limit=limit):
                if message.text:
                    messages.append({
                        'id': message.id,
                        'date': message.date.strftime('%Y-%m-%d %H:%M:%S'),
                        'text': message.text[:200] + ('...' if len(message.text) > 200 else '')
                    })
            
            result = f"📨 Last {len(messages)} messages from {getattr(entity, 'title', channel_id)}:\n\n"
            for msg in messages:
                result += f"[{msg['date']}] (ID: {msg['id']})\n{msg['text']}\n{'='*40}\n"
            
            return result
            
        except Exception as e:
            return f"❌ Error getting messages: {str(e)}"
    
    async def _telethon_send(self, chat_id, message):
        """Send message via Telethon"""
        try:
            if not self.bot.forwarder.telethon_client or not self.bot.forwarder.telethon_client.is_connected():
                return "❌ Telethon not connected"
            
            # Get entity
            try:
                entity = await self.bot.forwarder.telethon_client.get_entity(int(chat_id))
            except ValueError:
                entity = await self.bot.forwarder.telethon_client.get_entity(chat_id)
            
            # Send message
            sent_message = await self.bot.forwarder.telethon_client.send_message(entity, message)
            
            return f"✅ Message sent successfully (ID: {sent_message.id})"
            
        except Exception as e:
            return f"❌ Error sending message: {str(e)}"
    
    async def _telethon_session_info(self):
        """Get Telethon session info"""
        try:
            if not self.bot.forwarder.telethon_client or not self.bot.forwarder.telethon_client.is_connected():
                return "❌ Telethon not connected"
            
            me = await self.bot.forwarder.telethon_client.get_me()
            
            info = f"📱 Session Info:\n"
            info += f"User ID: {me.id}\n"
            info += f"Username: @{me.username if me.username else 'None'}\n"
            info += f"Name: {me.first_name} {me.last_name if me.last_name else ''}\n"
            info += f"Phone: {me.phone if hasattr(me, 'phone') else 'Hidden'}\n"
            info += f"Premium: {'Yes' if getattr(me, 'premium', False) else 'No'}\n"
            
            return info
            
        except Exception as e:
            return f"❌ Error getting session info: {str(e)}"
    
    def _show_help(self):
        """Show help message"""
        return """Available commands:

🔧 FORWARDER:
  • forwarder.status - forwarder status
  • forwarder.start - start forwarder
  • forwarder.stop - stop forwarder
  • forwarder.channels - list monitored channels

🤖 BOT:
  • bot.balance - check balance
  • bot.positions - active positions
  • bot.test_api - test API connection

📱 TELETHON API:
  • telethon.connect - connect Telethon
  • telethon.disconnect - disconnect
  • telethon.dialogs [limit] - list dialogs
  • telethon.channel_info <id> - channel info
  • telethon.messages <id> [limit] - get messages
  • telethon.send <id> <message> - send message
  • telethon.session_info - session info

📊 SYSTEM:
  • clear - clear console
  • help - show this help"""


# === GLOBAL INSTANCES ===
bot = TelegramTradingBot()
console_manager = ConsoleManager(bot)


# === SOCKET.IO HANDLERS ===
@socketio.on('connect')
def handle_connect():
    """Handle Socket.IO connection"""
    try:
        ws_logger.update_client_count(ws_logger.clients_connected + 1)
        emit('connected', {'message': 'Connected to Socket.IO'})
        ws_logger.log('🔌 Socket.IO client connected', 'info')
    except Exception as e:
        logger.error(f"Socket.IO connect error: {e}")


@socketio.on('disconnect')
def handle_disconnect():
    """Handle Socket.IO disconnection"""
    try:
        ws_logger.update_client_count(max(0, ws_logger.clients_connected - 1))
        ws_logger.log('🔌 Socket.IO client disconnected', 'info')
    except Exception as e:
        logger.error(f"Socket.IO disconnect error: {e}")


@socketio.on('request_status')
def handle_status_request():
    """Send current status via Socket.IO"""
    try:
        status = {
            'telegram_bot': getattr(bot, 'telegram_running', False),
            'forwarder': getattr(bot.forwarder, 'forwarder_running', False) if hasattr(bot, 'forwarder') else False,
            'monitoring': getattr(bot.position_manager, 'monitoring_active', False) if hasattr(bot, 'position_manager') else False,
            'console_redirect': getattr(console_manager, 'redirect_active', False) if hasattr(console_manager, 'redirect_active') else False
        }
        emit('status_update', status)
    except Exception as e:
        logger.error(f"Socket.IO status error: {e}")
        emit('error', {'message': 'Failed to get status'})


# === FLASK ROUTES ===
@app.route('/')
def index():
    """Render main page - POPRAWIONE!"""
    try:
        # Sprawdź czy plik HTML istnieje
        if os.path.exists('templates/index.html'):
            # Używaj standardowego render_template Flask
            return render_template('index.html')
        else:
            # Jeśli nie ma pliku, zwróć błąd setup
            return """
            <!DOCTYPE html>
            <html>
            <head>
                <title>Trading Bot - Setup Required</title>
                <style>
                    body { font-family: Arial, sans-serif; padding: 50px; background-color: #f5f5f5; }
                    .container { max-width: 800px; margin: 0 auto; background: white; padding: 30px; border-radius: 10px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
                    h1 { color: #2E86AB; }
                    .error { background-color: #f8d7da; color: #721c24; padding: 15px; border-radius: 5px; margin: 20px 0; }
                    .info { background-color: #d1ecf1; color: #0c5460; padding: 15px; border-radius: 5px; margin: 20px 0; }
                    code { background-color: #e9ecef; padding: 2px 5px; border-radius: 3px; }
                </style>
            </head>
            <body>
                <div class="container">
                    <h1>🚀 Trading Bot - Setup Required</h1>
                    <div class="error">
                        <strong>⚠️ Brak pliku HTML!</strong><br>
                        Nie znaleziono pliku <code>templates/index.html</code>
                    </div>
                    <div class="info">
                        <strong>📋 Instrukcje:</strong><br><br>
                        1. Utwórz folder <code>templates</code> w tym samym katalogu co <code>app.py</code><br>
                        2. Zapisz plik HTML z interfejsem jako <code>templates/index.html</code><br>
                        3. Odśwież stronę<br><br>
                        <strong>Struktura katalogów:</strong><br>
                        <pre>
trading-bot/
├── app.py              (ten plik)
├── templates/
│   └── index.html      (brakujący plik)
├── config.ini
└── bot_trading.log
                        </pre>
                    </div>
                </div>
            </body>
            </html>
            """
    except Exception as e:
        return f"""
        <html>
        <head><title>Trading Bot - Error</title></head>
        <body>
            <h1>🚀 Trading Bot</h1>
            <div style="background: #f8d7da; color: #721c24; padding: 15px; border-radius: 5px; margin: 20px;">
                <strong>❌ Błąd renderowania:</strong><br>
                {str(e)}<br><br>
                Sprawdź czy plik <code>templates/index.html</code> istnieje i jest poprawny.
            </div>
        </body>
        </html>
        """


# Health check endpoint
@app.route('/api/health', methods=['GET'])
def health_check():
    """Health check endpoint"""
    try:
        return jsonify({
            'status': 'ok',
            'message': 'Trading Bot API is running',
            'timestamp': datetime.now().isoformat(),
            'bot_initialized': hasattr(bot, 'config') and bot.config is not None,
            'socketio_clients': ws_logger.clients_connected
        })
    except Exception as e:
        return jsonify({
            'status': 'error',
            'error': str(e)
        }), 500


# API Routes
@app.route('/api/config', methods=['GET', 'POST'])
def handle_config():
    """Get or update configuration"""
    try:
        if request.method == 'GET':
            # Safely get config values with defaults
            config_data = {
                'telegram_token': getattr(bot, 'telegram_token', ''),
                'telegram_chat_id': getattr(bot, 'telegram_chat_id', ''),
                'bybit_api_key': getattr(bot, 'bybit_api_key', ''),
                'bybit_api_secret': getattr(bot, 'bybit_api_secret', ''),
                'bybit_subaccount': getattr(bot, 'bybit_subaccount', ''),
                'bybit_platform': getattr(bot, 'bybit_platform', 'bybitglobal'),
                'position_mode': getattr(bot, 'position_mode', 'one_way'),
                'default_leverage': getattr(bot, 'default_leverage', 10),
                'default_amount': getattr(bot, 'default_amount', 100),
                'use_percentage': getattr(bot, 'use_percentage', False),
                'use_demo_account': getattr(bot, 'use_demo_account', True),
                'auto_tp_sl': getattr(bot, 'auto_tp_sl', True),
                'auto_breakeven': getattr(bot, 'auto_breakeven', True),
                'auto_execute_signals': getattr(bot, 'auto_execute_signals', False),
                'max_position_size': getattr(bot, 'max_position_size', 1000),
                'risk_percent': getattr(bot, 'risk_percent', 2)
            }
            
            # Safely get forwarder config
            if hasattr(bot, 'forwarder') and bot.forwarder:
                config_data.update({
                    'forwarder_api_id': str(getattr(bot.forwarder, 'api_id', '')) if getattr(bot.forwarder, 'api_id', None) else '',
                    'forwarder_api_hash': getattr(bot.forwarder, 'api_hash', ''),
                    'forwarder_phone_number': getattr(bot.forwarder, 'phone_number', ''),
                    'forwarder_target_chat_id': getattr(bot.forwarder, 'target_chat_id', ''),
                    'forward_all_messages': getattr(bot.forwarder, 'forward_all_messages', False)
                })
            else:
                config_data.update({
                    'forwarder_api_id': '',
                    'forwarder_api_hash': '',
                    'forwarder_phone_number': '',
                    'forwarder_target_chat_id': '',
                    'forward_all_messages': False
                })
            
            return jsonify(config_data)
        
        else:  # POST
            try:
                data = request.json
                if not data:
                    return jsonify({'success': False, 'error': 'No data provided'}), 400
                
                # Update config
                bot.telegram_token = data.get('telegram_token', '')
                bot.telegram_chat_id = data.get('telegram_chat_id', '')
                bot.bybit_api_key = data.get('bybit_api_key', '')
                bot.bybit_api_secret = data.get('bybit_api_secret', '')
                bot.bybit_subaccount = data.get('bybit_subaccount', '')
                bot.bybit_platform = data.get('bybit_platform', 'bybitglobal')
                bot.position_mode = data.get('position_mode', 'one_way')
                
                # Save config
                if bot.save_config():
                    return jsonify({'success': True, 'message': 'Configuration saved'})
                else:
                    return jsonify({'success': False, 'error': 'Failed to save configuration'}), 500
                    
            except Exception as e:
                logger.error(f"Error saving config: {e}")
                return jsonify({'success': False, 'error': str(e)}), 500
                
    except Exception as e:
        logger.error(f"Error in handle_config: {e}")
        return jsonify({'success': False, 'error': f'Server error: {str(e)}'}), 500


@app.route('/api/test-connection', methods=['POST'])
def test_connection():
    """Test API connection"""
    try:
        if bot.initialize_bybit_client():
            platform = 'bybitglobal.com' if bot.bybit_platform == 'bybitglobal' else 'bybit.com'
            return jsonify({
                'success': True,
                'platform': platform,
                'demo': bot.use_demo_account
            })
        else:
            return jsonify({'success': False, 'error': 'Connection failed'}), 400
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/subaccounts', methods=['GET'])
def get_subaccounts():
    """Get list of subaccounts"""
    try:
        subaccounts = bot.get_subaccounts()
        formatted_subs = []
        
        for sub in subaccounts:
            formatted_subs.append({
                'uid': sub.get('uid'),
                'display': f"{sub.get('memberName', 'Unknown')} ({sub.get('uid')})"
            })
        
        return jsonify({'success': True, 'subaccounts': formatted_subs})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/profiles', methods=['GET', 'POST'])
def handle_profiles():
    """Get all profiles or save new profile"""
    if request.method == 'GET':
        return jsonify({
            'success': True,
            'profiles': bot.profile_manager.profiles
        })
    
    else:  # POST
        try:
            data = request.json
            name = data.get('name')
            
            if not name:
                return jsonify({'success': False, 'error': 'Profile name required'}), 400
            
            if bot.save_current_as_profile(name):
                return jsonify({'success': True, 'message': f'Profile {name} saved'})
            else:
                return jsonify({'success': False, 'error': 'Failed to save profile'}), 500
                
        except Exception as e:
            return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/profiles/<name>/load', methods=['POST'])
def load_profile(name):
    """Load a profile"""
    try:
        if bot.load_profile(name):
            return jsonify({'success': True, 'message': f'Profile {name} loaded'})
        else:
            return jsonify({'success': False, 'error': 'Profile not found'}), 404
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/profiles/<name>', methods=['DELETE'])
def delete_profile(name):
    """Delete a profile"""
    try:
        if bot.profile_manager.delete_profile(name):
            return jsonify({'success': True, 'message': f'Profile {name} deleted'})
        else:
            return jsonify({'success': False, 'error': 'Profile not found'}), 404
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/trading-settings', methods=['POST'])
def update_trading_settings():
    """Update trading settings"""
    try:
        data = request.json
        
        bot.default_leverage = int(data.get('default_leverage', 10))
        bot.default_amount = float(data.get('default_amount', 100))
        bot.use_percentage = data.get('use_percentage', False)
        bot.use_demo_account = data.get('use_demo_account', True)
        bot.auto_tp_sl = data.get('auto_tp_sl', True)
        bot.auto_breakeven = data.get('auto_breakeven', True)
        bot.max_position_size = float(data.get('max_position_size', 1000))
        bot.risk_percent = float(data.get('risk_percent', 2))
        
        if bot.save_config():
            return jsonify({'success': True, 'message': 'Trading settings saved'})
        else:
            return jsonify({'success': False, 'error': 'Failed to save settings'}), 500
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/balance', methods=['GET'])
def get_balance():
    """Get wallet balance"""
    try:
        balance = bot.get_wallet_balance()
        if balance:
            return jsonify(balance)
        else:
            return jsonify({'success': False, 'error': 'Failed to get balance'}), 400
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/analyze-signal', methods=['POST'])
def analyze_signal():
    """Analyze trading signal"""
    try:
        data = request.json
        signal_text = data.get('signal', '')
        
        signal = bot.parse_trading_signal(signal_text)
        if signal:
            analysis = bot.analyze_trading_signal(signal)
            return jsonify({
                'success': True,
                'signal': signal,
                'analysis': analysis
            })
        else:
            return jsonify({'success': False, 'error': 'Signal not recognized'}), 400
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/execute-trade', methods=['POST'])
def execute_trade():
    """Execute trade from signal"""
    try:
        data = request.json
        signal = data.get('signal')
        
        if not signal:
            return jsonify({'success': False, 'error': 'No signal provided'}), 400
        
        result = bot.execute_trade(signal)
        success = '✅' in result
        
        return jsonify({
            'success': success,
            'message': result
        })
        
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/telegram/start', methods=['POST'])
def start_telegram():
    """Start Telegram bot"""
    try:
        # Get checkbox state from frontend
        data = request.json or {}
        
        # Update auto-execute from checkbox if present
        if 'auto_execute' in data:
            bot.auto_execute_signals = bool(data.get('auto_execute', False))
            bot.save_config()  # Save the updated setting
            ws_logger.log(f"🤖 Auto-handel ustawiony na: {bot.auto_execute_signals}", 'info')
        
        # Validate configuration
        if not bot.telegram_token:
            return jsonify({
                'success': False,
                'error': 'Brak tokenu bota Telegram. Wprowadź token w zakładce Konfiguracja.'
            }), 400
        
        if bot.start_telegram_bot():
            return jsonify({'success': True, 'message': 'Telegram bot started'})
        else:
            return jsonify({'success': False, 'error': 'Nie udało się uruchomić bota Telegram'}), 500
    except Exception as e:
        logger.error(f"Error starting Telegram bot: {e}")
        return jsonify({'success': False, 'error': f'Błąd serwera: {str(e)}'}), 500


@app.route('/api/telegram/stop', methods=['POST'])
def stop_telegram():
    """Stop Telegram bot"""
    try:
        if bot.stop_telegram_bot():
            return jsonify({'success': True, 'message': 'Telegram bot stopped'})
        else:
            return jsonify({'success': False, 'error': 'Failed to stop bot'}), 400
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/telegram/chat-id', methods=['GET'])
def get_chat_id():
    """Get Telegram chat ID"""
    try:
        chat_id = bot.get_telegram_chat_id()
        if chat_id:
            return jsonify({'success': True, 'chat_id': chat_id})
        else:
            return jsonify({'success': False, 'error': 'No chat ID found'}), 404
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/forwarder/config', methods=['POST'])
def update_forwarder_config():
    """Update forwarder configuration - FIXED VERSION"""
    try:
        data = request.json
        
        # Parsuj API ID bezpiecznie
        api_id_str = data.get('api_id', '').strip()
        if api_id_str and api_id_str.isdigit():
            bot.forwarder.api_id = int(api_id_str)
        else:
            bot.forwarder.api_id = None
        
        bot.forwarder.api_hash = data.get('api_hash', '').strip()
        bot.forwarder.phone_number = data.get('phone_number', '').strip()
        bot.forwarder.target_chat_id = data.get('target_chat_id', '').strip()
        bot.forwarder.forward_all_messages = data.get('forward_all_messages', False)
        
        # Zapisz konfigurację
        if bot.forwarder.save_forwarder_config():
            ws_logger.log("✅ Konfiguracja forwarderu zapisana pomyślnie", 'success')
            return jsonify({'success': True, 'message': 'Forwarder config saved'})
        else:
            ws_logger.log("❌ Błąd zapisu konfiguracji forwarderu", 'error')
            return jsonify({'success': False, 'error': 'Failed to save config'}), 500
            
    except Exception as e:
        logger.error(f"Error updating forwarder config: {e}")
        ws_logger.log(f"❌ Błąd update_forwarder_config: {e}", 'error')
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/forwarder/channels', methods=['GET'])
def get_forwarder_channels():
    """Get available channels - FIXED VERSION"""
    try:
        # Check if channels are already being loaded
        cache = bot.forwarder.get_cached_channels()
        if cache.get('is_loading'):
            return jsonify({
                'success': True,
                'channels': cache.get('channels', []),
                'loading': True,
                'cached': True
            })
        
        # Return cached channels if available and recent
        if cache.get('channels') and cache.get('last_update'):
            try:
                last_update = datetime.fromisoformat(cache.get('last_update'))
                # If channels were updated in the last 5 minutes, return cached
                if (datetime.now() - last_update).seconds < 300:
                    return jsonify({
                        'success': True,
                        'channels': cache.get('channels', []),
                        'cached': True,
                        'last_update': cache.get('last_update')
                    })
            except:
                pass
        
        # Validate configuration first
        if not bot.forwarder.api_id or not bot.forwarder.api_hash:
            return jsonify({
                'success': False,
                'error': 'Brak konfiguracji API. Najpierw wprowadź API ID i API Hash.'
            }), 400
        
        if not bot.forwarder.phone_number:
            return jsonify({
                'success': False,
                'error': 'Brak numeru telefonu. Wprowadź numer telefonu.'
            }), 400
        
        ws_logger.log("📱 API: Pobieranie listy kanałów...", 'info')
        
        # Pobierz kanały
        channels = bot.forwarder.get_channels_list()
        
        if channels is None:
            return jsonify({
                'success': False,
                'error': 'Nie udało się pobrać kanałów. Sprawdź konfigurację API.'
            }), 500
        elif isinstance(channels, list):
            ws_logger.log(f"✅ API: Zwracam {len(channels)} kanałów", 'success')
            return jsonify({
                'success': True, 
                'channels': channels,
                'cached': False
            })
        else:
            return jsonify({
                'success': False,
                'error': 'Nieoczekiwana odpowiedź z serwera'
            }), 500
            
    except Exception as e:
        logger.error(f"Error getting channels: {e}")
        ws_logger.log(f"❌ API Error: {str(e)}", 'error')
        return jsonify({'success': False, 'error': f'Błąd pobierania kanałów: {str(e)}'}), 500


@app.route('/api/forwarder/monitor', methods=['POST'])
def add_channel_to_monitoring():
    """Add channel to monitoring"""
    try:
        data = request.json
        channel_id = data.get('channel_id')
        channel_name = data.get('channel_name')
        
        if not channel_id or not channel_name:
            return jsonify({'success': False, 'error': 'Channel ID and name required'}), 400
        
        # Ensure channel_id is string for consistency
        channel_id = str(channel_id)
        
        # Check if channel already exists
        existing = [ch for ch in bot.forwarder.monitored_channels if ch['id'] == channel_id]
        if existing:
            return jsonify({'success': False, 'error': 'Channel already monitored'}), 400
        
        bot.forwarder.monitored_channels.append({
            'id': channel_id,
            'name': channel_name
        })
        
        if bot.forwarder.save_forwarder_config():
            # Emit update via Socket.IO
            socketio.emit('forwarder_channels_update', {
                'channels': bot.forwarder.available_channels,
                'monitored': bot.forwarder.monitored_channels
            })
            return jsonify({'success': True, 'message': 'Channel added'})
        else:
            return jsonify({'success': False, 'error': 'Failed to save'}), 500
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/forwarder/monitor/<int:index>', methods=['DELETE'])
def remove_channel_from_monitoring(index):
    """Remove channel from monitoring"""
    try:
        if 0 <= index < len(bot.forwarder.monitored_channels):
            bot.forwarder.monitored_channels.pop(index)
            
            if bot.forwarder.save_forwarder_config():
                # Emit update via Socket.IO
                socketio.emit('forwarder_channels_update', {
                    'channels': bot.forwarder.available_channels,
                    'monitored': bot.forwarder.monitored_channels
                })
                return jsonify({'success': True, 'message': 'Channel removed'})
            else:
                return jsonify({'success': False, 'error': 'Failed to save'}), 500
        else:
            return jsonify({'success': False, 'error': 'Invalid index'}), 400
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/forwarder/monitored', methods=['GET'])
def get_monitored_channels():
    """Get monitored channels"""
    try:
        return jsonify({
            'success': True,
            'channels': bot.forwarder.monitored_channels
        })
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/forwarder/start', methods=['POST'])
def start_forwarder():
    """Start forwarder"""
    try:
        # Validate configuration before starting
        if not bot.forwarder.api_id or not bot.forwarder.api_hash:
            return jsonify({
                'success': False, 
                'error': 'Brak konfiguracji Telethon API. Wprowadź API ID i API Hash w zakładce FORWARDER.'
            }), 400
        
        if not bot.forwarder.phone_number:
            return jsonify({
                'success': False,
                'error': 'Brak numeru telefonu. Wprowadź numer telefonu w zakładce FORWARDER.'
            }), 400
        
        if not bot.forwarder.monitored_channels:
            return jsonify({
                'success': False,
                'error': 'Brak kanałów do monitorowania. Najpierw pobierz kanały i wybierz które chcesz monitorować.'
            }), 400
        
        if bot.forwarder.start_forwarder():
            return jsonify({'success': True, 'message': 'Forwarder started'})
        else:
            return jsonify({'success': False, 'error': 'Nie udało się uruchomić forwardera. Sprawdź logi.'})
    except Exception as e:
        logger.error(f"Error starting forwarder: {e}")
        return jsonify({'success': False, 'error': f'Błąd serwera: {str(e)}'}), 500


@app.route('/api/forwarder/stop', methods=['POST'])
def stop_forwarder():
    """Stop forwarder"""
    try:
        if bot.forwarder.stop_forwarder():
            return jsonify({'success': True, 'message': 'Forwarder stopped'})
        else:
            return jsonify({'success': False, 'error': 'Failed to stop forwarder'}), 400
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/console/command', methods=['POST'])
def execute_console_command():
    """Execute console command"""
    try:
        data = request.json
        command = data.get('command', '')
        
        # Create new event loop for this request
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        try:
            result = loop.run_until_complete(console_manager.execute_command(command))
            return jsonify({'success': True, 'message': result})
        finally:
            loop.close()
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/console/telethon/connect', methods=['POST'])
def console_telethon_connect():
    """Connect Telethon via console"""
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        try:
            result = loop.run_until_complete(console_manager._telethon_connect())
            
            return jsonify({
                'success': True,
                'status': 'connected' if console_manager.telethon_connected else 'failed',
                'message': result
            })
        finally:
            loop.close()
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/console/telethon/disconnect', methods=['POST'])
def console_telethon_disconnect():
    """Disconnect Telethon via console"""
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        try:
            result = loop.run_until_complete(console_manager._telethon_disconnect())
            return jsonify({'success': True, 'message': result})
        finally:
            loop.close()
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/console/telethon/dialogs', methods=['GET'])
def console_telethon_dialogs():
    """Get Telethon dialogs"""
    try:
        limit = request.args.get('limit', 20, type=int)
        
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        try:
            result = loop.run_until_complete(console_manager._telethon_dialogs(limit))
            
            if isinstance(result, dict):
                return jsonify(result)
            else:
                return jsonify({'success': False, 'error': result}), 400
        finally:
            loop.close()
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/positions', methods=['GET'])
def get_positions():
    """Get active positions"""
    try:
        positions = bot.position_manager.get_positions_summary()
        monitoring_active = bot.position_manager.monitoring_active
        
        return jsonify({
            'success': True,
            'positions': positions,
            'monitoring_active': monitoring_active
        })
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/positions/monitoring/start', methods=['POST'])
def start_position_monitoring():
    """Start position monitoring"""
    try:
        bot.position_manager.start_monitoring()
        return jsonify({'success': True, 'message': 'Monitoring started'})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/positions/monitoring/stop', methods=['POST'])
def stop_position_monitoring():
    """Stop position monitoring"""
    try:
        bot.position_manager.stop_monitoring()
        return jsonify({'success': True, 'message': 'Monitoring stopped'})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/positions/breakeven', methods=['POST'])
def set_breakeven():
    """Manually set position to breakeven"""
    try:
        data = request.json
        symbol = data.get('symbol', '').upper()
        
        if not symbol:
            return jsonify({'success': False, 'error': 'Symbol required'}), 400
        
        if bot.position_manager.move_sl_to_breakeven(symbol):
            return jsonify({'success': True, 'message': f'Breakeven set for {symbol}'})
        else:
            return jsonify({'success': False, 'error': 'Failed to set breakeven'}), 400
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/positions/<symbol>', methods=['DELETE'])
def remove_position(symbol):
    """Remove position from monitoring"""
    try:
        bot.position_manager.remove_position(symbol.upper())
        return jsonify({'success': True, 'message': f'Position {symbol} removed'})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/logs', methods=['GET'])
def get_logs():
    """Get application logs"""
    try:
        # Read log file
        logs = []
        if os.path.exists('bot_trading.log'):
            with open('bot_trading.log', 'r', encoding='utf-8') as f:
                logs = f.readlines()[-500:]  # Last 500 lines
        
        return jsonify({'success': True, 'logs': logs})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/logs', methods=['DELETE'])
def clear_logs():
    """Clear application logs"""
    try:
        if os.path.exists('bot_trading.log'):
            open('bot_trading.log', 'w').close()
        return jsonify({'success': True, 'message': 'Logs cleared'})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/auth/submit', methods=['POST'])
def submit_auth():
    """Submit authentication data"""
    try:
        data = request.json
        auth_value = data.get('auth_value', '')
        
        # Determine auth type based on content
        auth_type = 'code'
        if len(auth_value) > 10:  # Likely a password
            auth_type = 'password'
        
        # Add to auth queue
        auth_queue.put({
            'type': auth_type,
            'value': auth_value
        })
        
        return jsonify({'success': True, 'message': 'Auth submitted'})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500


# Error handlers
@app.errorhandler(404)
def not_found(error):
    """Handle 404 errors"""
    if request.path.startswith('/api/'):
        return jsonify({'error': 'API endpoint not found'}), 404
    return render_template_string("""
    <!DOCTYPE html>
    <html>
    <head><title>404 - Not Found</title></head>
    <body style="font-family: Arial; padding: 50px; text-align: center;">
        <h1>🚀 Trading Bot</h1>
        <h2>404 - Strona nie znaleziona</h2>
        <p><a href="/">← Powrót do aplikacji</a></p>
    </body>
    </html>
    """), 404

@app.errorhandler(500)
def internal_error(error):
    """Handle 500 errors"""
    logger.error(f"Internal server error: {error}")
    if request.path.startswith('/api/'):
        return jsonify({'error': 'Internal server error'}), 500
    return render_template_string("""
    <!DOCTYPE html>
    <html>
    <head><title>500 - Server Error</title></head>
    <body style="font-family: Arial; padding: 50px; text-align: center;">
        <h1>🚀 Trading Bot</h1>
        <h2>500 - Błąd serwera</h2>
        <p>Sprawdź logi aplikacji lub uruchom ponownie serwer.</p>
        <p><a href="/">← Powrót do aplikacji</a></p>
    </body>
    </html>
    """), 500

# Global error handler
@app.errorhandler(Exception)
def handle_exception(e):
    """Handle all uncaught exceptions"""
    logger.error(f"Unhandled exception: {e}", exc_info=True)
    
    # If it's an API request, return JSON
    if request.path.startswith('/api/'):
        return jsonify({
            'error': 'Internal server error',
            'message': str(e) if app.debug else 'An error occurred'
        }), 500
    
    # Otherwise return HTML
    return render_template_string("""
    <!DOCTYPE html>
    <html>
    <head><title>Error - Trading Bot</title></head>
    <body style="font-family: Arial; padding: 50px; text-align: center;">
        <h1>🚀 Trading Bot</h1>
        <h2>❌ Wystąpił błąd</h2>
        <p>{{ error_message }}</p>
        <p><a href="/">← Powrót do aplikacji</a></p>
    </body>
    </html>
    """, error_message=str(e) if app.debug else 'Wystąpił nieoczekiwany błąd'), 500


# Background thread to process message queue
def process_message_queue():
    """Process messages from queue and send via Socket.IO"""
    while True:
        try:
            if not message_queue.empty() and ws_logger.clients_connected > 0:
                message = message_queue.get()
                socketio.emit('message', message)
        except Exception as e:
            logger.error(f"Error processing message queue: {e}")
        time.sleep(0.1)


# Enhanced initialization with error handling
def initialize_application():
    """Initialize the application with proper error handling"""
    try:
        print("🚀 Initializing Trading Bot Application...")
        
        # Create required directories
        os.makedirs('templates', exist_ok=True)
        
        # Check critical files
        if not os.path.exists('templates/index.html'):
            print("⚠️  WARNING: templates/index.html not found!")
            print("   Application will run but frontend may not work properly.")
        
        # Initialize global instances
        global bot, console_manager
        
        print("✅ Application initialized successfully")
        return True
        
    except Exception as e:
        print(f"❌ Failed to initialize application: {e}")
        return False


# Start background thread
threading.Thread(target=process_message_queue, daemon=True).start()


if __name__ == '__main__':
    print("\n" + "="*60)
    print("🚀 TRADING BOT WEB APPLICATION - ULTIMATE PREMIUM EDITION")
    print("="*60)
    
    # Initialize application
    if not initialize_application():
        print("❌ Failed to initialize application. Exiting.")
        sys.exit(1)
    
    # Check setup
    if not setup_ok:
        print("⚠️  Setup issues detected but continuing...")
    
    print("📍 Otwórz w przeglądarce: http://localhost:5000")
    print("🌐 API Health Check: http://localhost:5000/api/health")
    print("💡 Debug mode: OFF")
    print("🔌 Socket.IO: ENABLED")
    print("="*60 + "\n")
    
    try:
        # Run Flask app with SocketIO
        socketio.run(
            app, 
            debug=False,  # Disable debug to avoid double initialization
            host='0.0.0.0', 
            port=5000,
            allow_unsafe_werkzeug=True  # For development
        )
    except Exception as e:
        print(f"❌ Failed to start server: {e}")
        sys.exit(1)