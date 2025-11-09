"""
============================================================
Multi-User Dynamic Kafka Consumer with Tabs (Node 3)
Big Data 2025 – UE23CS343AB2 Project 2
------------------------------------------------------------
Features:
 - 3 Independent Consumer Tabs (visible at top)
 - Each user can subscribe/unsubscribe independently
 - Real-time message consumption for all users
 - Live admin database updates
------------------------------------------------------------
"""

import streamlit as st
import threading
import time
import queue
import json
import requests
import logging
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable, KafkaError
from collections import defaultdict

# ============================================================
# CONFIGURATION
# ============================================================
BROKER = "10.147.17.172:9092"
ADMIN_API = "http://10.147.17.174:5000"
POLL_TIMEOUT_MS = 1000
UI_REFRESH_INTERVAL = 1
TOPIC_REFRESH_INTERVAL = 5
MAX_MESSAGES_DISPLAY = 50

# ============================================================
# LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

# ============================================================
# PAGE CONFIG - MUST BE FIRST
# ============================================================
st.set_page_config(
    page_title="Multi-User Kafka Consumer",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="collapsed"
)

# ============================================================
# HELPER FUNCTIONS
# ============================================================

def fetch_active_topics():
    try:
        response = requests.get(f"{ADMIN_API}/api/active_topics", timeout=5)
        if response.status_code == 200:
            return sorted(response.json()) if response.json() else []
        return []
    except Exception as e:
        logging.error(f"Failed to fetch topics: {e}")
        return []

def notify_admin_subscribe(user, topics):
    for topic in topics:
        try:
            requests.post(
                f"{ADMIN_API}/api/subscribe",
                json={"user_name": user, "topic_name": topic},
                timeout=5
            )
            logging.info(f"✅ Subscribed {user} to {topic}")
        except Exception as e:
            logging.error(f"Subscribe failed: {e}")

def notify_admin_unsubscribe(user, topics):
    for topic in topics:
        try:
            requests.post(
                f"{ADMIN_API}/api/unsubscribe",
                json={"user_name": user, "topic_name": topic},
                timeout=5
            )
            logging.info(f"🚫 Unsubscribed {user} from {topic}")
        except Exception as e:
            logging.error(f"Unsubscribe failed: {e}")

# ============================================================
# CONSUMER THREAD
# ============================================================

class ConsumerThread(threading.Thread):
    def __init__(self, username, consumer_id, message_queue):
        super().__init__(daemon=True, name=f"Consumer-{username}")
        self.username = username
        self.consumer_id = consumer_id
        self.message_queue = message_queue
        self.consumer = None
        self.running = True
        self.subscribed_topics = set()
        self.desired_topics = set()
        self.lock = threading.Lock()
        self.update_needed = False
        
    def update_subscription(self, topics):
        with self.lock:
            self.desired_topics = set(topics)
            self.update_needed = True
            
    def stop(self):
        self.running = False
        if self.consumer:
            try:
                self.consumer.close(autocommit=True)
                logging.info(f"✅ {self.username} consumer closed")
            except:
                pass
    
    def run(self):
        try:
            # Create consumer with EARLIEST offset
            self.consumer = KafkaConsumer(
                bootstrap_servers=[BROKER],
                group_id=f"group_{self.username}_{self.consumer_id}",
                auto_offset_reset="earliest",  # 👈 READ FROM BEGINNING
                enable_auto_commit=True,
                auto_commit_interval_ms=3000,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                consumer_timeout_ms=POLL_TIMEOUT_MS,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000
            )
            logging.info(f"✅ Consumer ready for {self.username}")
            
            msg_count = defaultdict(int)
            
            while self.running:
                # Check for subscription updates
                with self.lock:
                    if self.update_needed:
                        if self.desired_topics:
                            self.consumer.subscribe(list(self.desired_topics))
                            self.subscribed_topics = self.desired_topics.copy()
                            logging.info(f"{self.username} subscribed to: {self.subscribed_topics}")
                        else:
                            self.consumer.unsubscribe()
                            self.subscribed_topics = set()
                        self.update_needed = False
                
                # Poll messages
                if self.subscribed_topics:
                    records = self.consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
                    
                    for tp, messages in records.items():
                        for msg in messages:
                            try:
                                data = msg.value
                                msg_count[msg.topic] += 1
                                
                                self.message_queue.put({
                                    "type": "message",
                                    "username": self.username,
                                    "topic": msg.topic,
                                    "partition": msg.partition,
                                    "offset": msg.offset,
                                    "timestamp": datetime.fromtimestamp(msg.timestamp/1000).strftime("%H:%M:%S"),
                                    "title": data.get("title", "No title")[:80],
                                    "author": data.get("author", "Unknown"),
                                    "score": data.get("score", 0),
                                    "source": data.get("source", "unknown"),
                                    "count": msg_count[msg.topic]
                                })
                            except Exception as e:
                                logging.error(f"Message error: {e}")
                else:
                    time.sleep(0.5)
                    
        except Exception as e:
            logging.error(f"Consumer error for {self.username}: {e}")
            self.message_queue.put({
                "type": "error",
                "username": self.username,
                "message": f"Error: {str(e)}"
            })

# ============================================================
# SESSION STATE INIT
# ============================================================

if "initialized" not in st.session_state:
    st.session_state.initialized = True
    st.session_state.active_topics = []
    st.session_state.last_refresh = 0
    
    # Initialize 3 consumers
    for i in range(3):
        prefix = f"c{i}"
        st.session_state[f"{prefix}_username"] = f"user{i+1}"
        st.session_state[f"{prefix}_thread"] = None
        st.session_state[f"{prefix}_queue"] = queue.Queue()
        st.session_state[f"{prefix}_messages"] = []
        st.session_state[f"{prefix}_running"] = False
        st.session_state[f"{prefix}_subscribed"] = []
        st.session_state[f"{prefix}_stats"] = defaultdict(int)

# ============================================================
# MAIN UI
# ============================================================

st.title("📡 Multi-User Kafka Consumer Dashboard")
st.caption("3 Independent Consumers | Real-time Streaming | UE23CS343AB2 Project 2")

# Global refresh
col1, col2, col3 = st.columns([2, 1, 1])
with col1:
    st.metric("Available Topics", len(st.session_state.active_topics))
with col2:
    active = sum(st.session_state[f"c{i}_running"] for i in range(3))
    st.metric("Active Consumers", active)
with col3:
    if st.button("🔄 Refresh Topics", use_container_width=True):
        st.session_state.active_topics = fetch_active_topics()
        st.success(f"Found {len(st.session_state.active_topics)} topics")
        st.rerun()

# Auto-refresh topics
if time.time() - st.session_state.last_refresh > TOPIC_REFRESH_INTERVAL:
    st.session_state.active_topics = fetch_active_topics()
    st.session_state.last_refresh = time.time()

st.divider()

# ============================================================
# 👇 TABS FOR 3 CONSUMERS - THIS IS THE KEY PART
# ============================================================

tab1, tab2, tab3 = st.tabs([
    "👤 Consumer 1",
    "👤 Consumer 2", 
    "👤 Consumer 3"
])

# ============================================================
# RENDER EACH TAB
# ============================================================

def render_consumer(tab, consumer_idx):
    prefix = f"c{consumer_idx}"
    
    with tab:
        # Two columns: controls | messages
        left, right = st.columns([1, 2])
        
        # ===== LEFT: CONTROLS =====
        with left:
            st.subheader("⚙️ Controls")
            
            # Username
            username = st.text_input(
                "Username",
                value=st.session_state[f"{prefix}_username"],
                key=f"{prefix}_user_input",
                disabled=st.session_state[f"{prefix}_running"]
            ).strip() or f"user{consumer_idx+1}"
            st.session_state[f"{prefix}_username"] = username
            
            st.divider()
            
            # Topic selection
            if st.session_state.active_topics:
                selected = st.multiselect(
                    "Select Topics",
                    options=st.session_state.active_topics,
                    default=st.session_state[f"{prefix}_subscribed"],
                    key=f"{prefix}_topics"
                )
            else:
                st.warning("No topics available")
                selected = []
            
            st.divider()
            
            # Start/Stop buttons
            c1, c2 = st.columns(2)
            with c1:
                start = st.button(
                    "▶️ Start",
                    key=f"{prefix}_start",
                    type="primary",
                    disabled=st.session_state[f"{prefix}_running"],
                    use_container_width=True
                )
            with c2:
                stop = st.button(
                    "⏹ Stop",
                    key=f"{prefix}_stop",
                    disabled=not st.session_state[f"{prefix}_running"],
                    use_container_width=True
                )
            
            # Update button (only when running)
            if st.session_state[f"{prefix}_running"]:
                update = st.button(
                    "🔄 Update Subscription",
                    key=f"{prefix}_update",
                    use_container_width=True
                )
            else:
                update = False
            
            st.divider()
            
            # Status
            if st.session_state[f"{prefix}_running"]:
                st.success("🟢 Active")
                st.metric("Subscribed", len(st.session_state[f"{prefix}_subscribed"]))
                st.metric("Messages", len(st.session_state[f"{prefix}_messages"]))
                
                if st.session_state[f"{prefix}_stats"]:
                    st.write("**Per Topic:**")
                    for t, c in st.session_state[f"{prefix}_stats"].items():
                        st.write(f"  • {t}: {c}")
            else:
                st.info("⚪ Stopped")
            
            # === BUTTON ACTIONS ===
            if start:
                if not selected:
                    st.error("Select at least 1 topic!")
                else:
                    # Clear old data
                    st.session_state[f"{prefix}_queue"] = queue.Queue()
                    st.session_state[f"{prefix}_messages"] = []
                    st.session_state[f"{prefix}_stats"] = defaultdict(int)
                    
                    # Start thread
                    thread = ConsumerThread(username, prefix, st.session_state[f"{prefix}_queue"])
                    thread.update_subscription(selected)
                    thread.start()
                    
                    st.session_state[f"{prefix}_thread"] = thread
                    st.session_state[f"{prefix}_running"] = True
                    st.session_state[f"{prefix}_subscribed"] = selected
                    
                    notify_admin_subscribe(username, selected)
                    st.success(f"✅ Started!")
                    st.rerun()
            
            if stop:
                if st.session_state[f"{prefix}_thread"]:
                    st.session_state[f"{prefix}_thread"].stop()
                    st.session_state[f"{prefix}_running"] = False
                    notify_admin_unsubscribe(username, st.session_state[f"{prefix}_subscribed"])
                    st.success("🛑 Stopped")
                    st.rerun()
            
            if update:
                thread = st.session_state[f"{prefix}_thread"]
                if thread:
                    old = set(st.session_state[f"{prefix}_subscribed"])
                    new = set(selected)
                    
                    added = new - old
                    removed = old - new
                    
                    thread.update_subscription(selected)
                    
                    if added:
                        notify_admin_subscribe(username, added)
                    if removed:
                        notify_admin_unsubscribe(username, removed)
                    
                    st.session_state[f"{prefix}_subscribed"] = selected
                    st.success("✅ Updated!")
                    st.rerun()
        
        # ===== RIGHT: MESSAGES =====
        with right:
            st.subheader(f"📨 Live Messages - {username}")
            
            # Process queue
            if st.session_state[f"{prefix}_running"]:
                while not st.session_state[f"{prefix}_queue"].empty():
                    try:
                        msg = st.session_state[f"{prefix}_queue"].get_nowait()
                        st.session_state[f"{prefix}_messages"].append(msg)
                        
                        if msg.get("type") == "message":
                            st.session_state[f"{prefix}_stats"][msg["topic"]] += 1
                    except:
                        break
                
                # Keep last N
                if len(st.session_state[f"{prefix}_messages"]) > MAX_MESSAGES_DISPLAY:
                    st.session_state[f"{prefix}_messages"] = st.session_state[f"{prefix}_messages"][-MAX_MESSAGES_DISPLAY:]
            
            # Display messages
            messages = [m for m in st.session_state[f"{prefix}_messages"] if m.get("type") == "message"]
            
            if messages:
                for msg in reversed(messages[-15:]):  # Last 15
                    with st.container():
                        c1, c2 = st.columns([3, 1])
                        with c1:
                            st.markdown(f"**[{msg['topic']}]** {msg['title']}")
                        with c2:
                            st.caption(f"⭐{msg['score']} | {msg['timestamp']}")
                        st.caption(f"👤 {msg['author']} | 🔢 #{msg['count']} | Offset: {msg['offset']}")
                        st.divider()
            else:
                if st.session_state[f"{prefix}_running"]:
                    st.info("🕐 Waiting for messages...")
                else:
                    st.info("👆 Start consumer to see messages")

# ============================================================
# RENDER ALL 3 TABS
# ============================================================

render_consumer(tab1, 0)
render_consumer(tab2, 1)
render_consumer(tab3, 2)

# ============================================================
# AUTO-REFRESH
# ============================================================

any_running = any(st.session_state[f"c{i}_running"] for i in range(3))
if any_running:
    time.sleep(UI_REFRESH_INTERVAL)
    st.rerun()

# Footer
st.divider()
st.caption(f"Broker: {BROKER} | Admin: {ADMIN_API} | Offset: earliest (reads all messages)")
