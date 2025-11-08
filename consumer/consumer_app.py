"""
============================================================
Dynamic Kafka Consumer with Streamlit UI (Node 3)
Big Data 2025 – UE23CS343AB2 Project 2
------------------------------------------------------------
Implements:
 - Dynamic subscription/unsubscription to active topics
 - Real-time message consumption with proper offset management
 - Multi-threaded consumer with safe concurrency
 - Live UI updates showing consumed messages
 - Proper error handling and reconnection logic
------------------------------------------------------------
Author: <Your Name>
Node: Consumer (Node 3)
============================================================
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
BROKER = "10.147.17.172:9092"           # Kafka Broker
ADMIN_API = "http://10.147.17.174:5000" # Admin + DB
POLL_TIMEOUT_MS = 1000                  # Kafka poll timeout
UI_REFRESH_INTERVAL = 1                 # UI refresh rate (seconds)
TOPIC_REFRESH_INTERVAL = 5              # Check for new topics every 5s
MAX_MESSAGES_DISPLAY = 100              # Keep last N messages in UI

# ============================================================
# LOGGING SETUP
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

# ============================================================
# STREAMLIT PAGE CONFIG
# ============================================================
st.set_page_config(
    page_title="Kafka Consumer - Dynamic Stream",
    page_icon="📡",
    layout="wide"
)

# ============================================================
# HELPER FUNCTIONS
# ============================================================

def fetch_active_topics():
    """Fetch list of active topics from Admin API."""
    try:
        response = requests.get(f"{ADMIN_API}/api/active_topics", timeout=5)
        if response.status_code == 200:
            topics = response.json()
            return sorted(topics) if topics else []
        return []
    except Exception as e:
        logging.error(f"Failed to fetch active topics: {e}")
        return []

def notify_admin_subscribe(user, topics):
    """Notify admin API about new subscriptions."""
    for topic in topics:
        try:
            response = requests.post(
                f"{ADMIN_API}/api/subscribe",
                json={"user_name": user, "topic_name": topic},
                timeout=5
            )
            if response.status_code in [200, 201]:
                logging.info(f"✅ Subscribed {user} to {topic}")
        except Exception as e:
            logging.error(f"Failed to notify subscription for {topic}: {e}")

def notify_admin_unsubscribe(user, topics):
    """Notify admin API about unsubscriptions."""
    for topic in topics:
        try:
            response = requests.post(
                f"{ADMIN_API}/api/unsubscribe",
                json={"user_name": user, "topic_name": topic},
                timeout=5
            )
            if response.status_code == 200:
                logging.info(f"🚫 Unsubscribed {user} from {topic}")
        except Exception as e:
            logging.error(f"Failed to notify unsubscription for {topic}: {e}")

# ============================================================
# CONSUMER THREAD CLASS
# ============================================================

class DynamicConsumerThread(threading.Thread):
    """
    Background thread that:
    1. Maintains Kafka consumer connection
    2. Dynamically subscribes/unsubscribes to topics
    3. Polls messages and puts them in queue
    4. Handles errors and reconnection
    """
    
    def __init__(self, username, message_queue):
        super().__init__(daemon=True)
        self.username = username
        self.message_queue = message_queue
        self.consumer = None
        self.running = True
        self.subscribed_topics = set()
        self.desired_topics = set()
        self.topics_lock = threading.Lock()
        self.reconnect_needed = False
        
    def update_subscription(self, new_topics):
        """Update desired topic list (thread-safe)."""
        with self.topics_lock:
            self.desired_topics = set(new_topics)
            self.reconnect_needed = True
            
    def stop(self):
        """Gracefully stop the consumer."""
        self.running = False
        if self.consumer:
            try:
                self.consumer.close(autocommit=True)
                logging.info("✅ Consumer closed gracefully")
            except Exception as e:
                logging.error(f"Error closing consumer: {e}")
    
    def create_consumer(self):
        """Create a new Kafka consumer instance."""
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=[BROKER],
                group_id=f"consumer_group_{self.username}",
                auto_offset_reset="earliest",  # Read from beginning for testing
                enable_auto_commit=True,
                auto_commit_interval_ms=5000,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                consumer_timeout_ms=POLL_TIMEOUT_MS,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
                max_poll_interval_ms=300000
            )
            logging.info(f"✅ Kafka consumer created for user: {self.username}")
            return consumer
        except NoBrokersAvailable:
            logging.error(f"❌ Kafka broker unavailable at {BROKER}")
            self.message_queue.put({
                "type": "error",
                "message": f"❌ Cannot connect to Kafka broker at {BROKER}"
            })
            return None
        except Exception as e:
            logging.error(f"❌ Consumer creation failed: {e}")
            self.message_queue.put({
                "type": "error",
                "message": f"❌ Consumer error: {str(e)}"
            })
            return None
    
    def subscribe_to_topics(self, topics):
        """Subscribe consumer to specified topics."""
        if not topics:
            if self.consumer:
                self.consumer.unsubscribe()
            self.subscribed_topics = set()
            logging.info("🚫 Unsubscribed from all topics")
            return
        
        try:
            self.consumer.subscribe(list(topics))
            self.subscribed_topics = set(topics)
            logging.info(f"📡 Subscribed to topics: {', '.join(topics)}")
            self.message_queue.put({
                "type": "info",
                "message": f"📡 Listening to: {', '.join(topics)}"
            })
        except Exception as e:
            logging.error(f"Subscription failed: {e}")
            self.message_queue.put({
                "type": "error",
                "message": f"Subscription failed: {str(e)}"
            })
    
    def run(self):
        """Main consumer loop."""
        logging.info("🚀 Consumer thread started")
        
        # Create initial consumer
        self.consumer = self.create_consumer()
        if not self.consumer:
            return
        
        message_count = defaultdict(int)
        
        while self.running:
            try:
                # Check if subscription needs update
                with self.topics_lock:
                    if self.reconnect_needed:
                        if self.desired_topics != self.subscribed_topics:
                            self.subscribe_to_topics(self.desired_topics)
                        self.reconnect_needed = False
                
                # Poll for messages
                if self.subscribed_topics:
                    records = self.consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
                    
                    for topic_partition, messages in records.items():
                        for message in messages:
                            try:
                                data = message.value
                                message_count[message.topic] += 1
                                
                                # Format message for display
                                msg_data = {
                                    "type": "message",
                                    "topic": message.topic,
                                    "partition": message.partition,
                                    "offset": message.offset,
                                    "timestamp": datetime.fromtimestamp(
                                        message.timestamp / 1000
                                    ).strftime("%H:%M:%S"),
                                    "title": data.get("title", "No title"),
                                    "author": data.get("author", "Unknown"),
                                    "score": data.get("score", 0),
                                    "source": data.get("source", "unknown"),
                                    "count": message_count[message.topic]
                                }
                                
                                self.message_queue.put(msg_data)
                                logging.info(
                                    f"📩 [{message.topic}] Offset {message.offset}: "
                                    f"{data.get('title', 'No title')[:50]}"
                                )
                                
                            except Exception as e:
                                logging.error(f"Error processing message: {e}")
                else:
                    time.sleep(0.5)
                    
            except KafkaError as e:
                logging.error(f"Kafka error: {e}")
                self.message_queue.put({
                    "type": "error",
                    "message": f"Kafka error: {str(e)}"
                })
                time.sleep(2)
            except Exception as e:
                logging.error(f"Unexpected error in consumer loop: {e}")
                time.sleep(1)
        
        logging.info("🛑 Consumer thread stopped")

# ============================================================
# SESSION STATE INITIALIZATION
# ============================================================

if "consumer_thread" not in st.session_state:
    st.session_state.consumer_thread = None

if "message_queue" not in st.session_state:
    st.session_state.message_queue = queue.Queue()

if "messages" not in st.session_state:
    st.session_state.messages = []

if "running" not in st.session_state:
    st.session_state.running = False

if "subscribed_topics" not in st.session_state:
    st.session_state.subscribed_topics = []

if "last_topic_refresh" not in st.session_state:
    st.session_state.last_topic_refresh = 0

if "active_topics" not in st.session_state:
    st.session_state.active_topics = []

if "message_stats" not in st.session_state:
    st.session_state.message_stats = defaultdict(int)

# ============================================================
# UI LAYOUT
# ============================================================

st.title("📡 Dynamic Kafka Consumer")
st.caption("Real-time content streaming with dynamic topic subscription | UE23CS343AB2 Project 2")

# Sidebar for controls
with st.sidebar:
    st.header("⚙️ Consumer Controls")
    
    # Username input
    username = st.text_input(
        "👤 Username",
        value="user1",
        help="Enter your username for subscription tracking"
    ).strip() or "user1"
    
    st.divider()
    
    # Refresh topics button
    if st.button("🔄 Refresh Available Topics", use_container_width=True):
        st.session_state.active_topics = fetch_active_topics()
        st.session_state.last_topic_refresh = time.time()
        if st.session_state.active_topics:
            st.success(f"Found {len(st.session_state.active_topics)} active topics")
        else:
            st.warning("No active topics found")
    
    # Auto-refresh topics periodically
    if time.time() - st.session_state.last_topic_refresh > TOPIC_REFRESH_INTERVAL:
        st.session_state.active_topics = fetch_active_topics()
        st.session_state.last_topic_refresh = time.time()
    
    # Topic selection
    if st.session_state.active_topics:
        selected_topics = st.multiselect(
            "📋 Select Topics to Subscribe",
            options=st.session_state.active_topics,
            default=st.session_state.subscribed_topics,
            help="Choose one or more topics to consume messages from"
        )
    else:
        st.info("No active topics available. Please start the Producer and Admin nodes.")
        selected_topics = []
    
    st.divider()
    
    # Start/Stop buttons
    col1, col2 = st.columns(2)
    
    with col1:
        if st.button("▶️ Start", use_container_width=True, type="primary"):
            if not selected_topics:
                st.error("Please select at least one topic!")
            elif not st.session_state.running:
                # Create new consumer thread
                st.session_state.message_queue = queue.Queue()
                st.session_state.messages = []
                st.session_state.message_stats = defaultdict(int)
                
                consumer_thread = DynamicConsumerThread(
                    username,
                    st.session_state.message_queue
                )
                consumer_thread.update_subscription(selected_topics)
                consumer_thread.start()
                
                st.session_state.consumer_thread = consumer_thread
                st.session_state.running = True
                st.session_state.subscribed_topics = selected_topics
                
                # Notify admin
                notify_admin_subscribe(username, selected_topics)
                
                st.success(f"✅ Consumer started for {username}")
    
    with col2:
        if st.button("⏹ Stop", use_container_width=True):
            if st.session_state.running and st.session_state.consumer_thread:
                # Stop consumer
                st.session_state.consumer_thread.stop()
                st.session_state.running = False
                
                # Notify admin
                notify_admin_unsubscribe(username, st.session_state.subscribed_topics)
                
                st.success("🛑 Consumer stopped")
    
    # Dynamic subscription update (while running)
    if st.session_state.running:
        if st.button("🔄 Update Subscription", use_container_width=True):
            if st.session_state.consumer_thread:
                st.session_state.consumer_thread.update_subscription(selected_topics)
                
                # Handle adds and removes
                added = set(selected_topics) - set(st.session_state.subscribed_topics)
                removed = set(st.session_state.subscribed_topics) - set(selected_topics)
                
                if added:
                    notify_admin_subscribe(username, added)
                if removed:
                    notify_admin_unsubscribe(username, removed)
                
                st.session_state.subscribed_topics = selected_topics
                st.success("✅ Subscription updated!")
    
    st.divider()
    
    # Status indicator
    if st.session_state.running:
        st.success("🟢 Consumer Active")
        st.metric("Subscribed Topics", len(st.session_state.subscribed_topics))
        st.metric("Total Messages", len(st.session_state.messages))
    else:
        st.info("⚪ Consumer Stopped")

# ============================================================
# MAIN DISPLAY AREA
# ============================================================

# Display current subscriptions
if st.session_state.subscribed_topics:
    st.subheader("📡 Active Subscriptions")
    cols = st.columns(len(st.session_state.subscribed_topics))
    for idx, topic in enumerate(st.session_state.subscribed_topics):
        with cols[idx]:
            msg_count = st.session_state.message_stats.get(topic, 0)
            st.metric(topic, f"{msg_count} msgs")

st.divider()

# Messages display area
st.subheader("📨 Live Message Stream")

# Create placeholder for messages
message_container = st.container()

# Process messages from queue
if st.session_state.running and st.session_state.consumer_thread:
    # Get all available messages from queue
    new_messages = []
    while not st.session_state.message_queue.empty():
        try:
            msg = st.session_state.message_queue.get_nowait()
            new_messages.append(msg)
        except queue.Empty:
            break
    
    # Add new messages to state
    if new_messages:
        st.session_state.messages.extend(new_messages)
        
        # Update stats
        for msg in new_messages:
            if msg.get("type") == "message":
                st.session_state.message_stats[msg["topic"]] += 1
        
        # Keep only last N messages
        if len(st.session_state.messages) > MAX_MESSAGES_DISPLAY:
            st.session_state.messages = st.session_state.messages[-MAX_MESSAGES_DISPLAY:]

# Display messages
with message_container:
    if st.session_state.messages:
        # Display in reverse chronological order (newest first)
        for msg in reversed(st.session_state.messages[-20:]):  # Show last 20
            if msg.get("type") == "message":
                with st.expander(
                    f"🔹 [{msg['topic']}] {msg['title'][:60]}... | {msg['timestamp']}",
                    expanded=False
                ):
                    col1, col2, col3 = st.columns(3)
                    with col1:
                        st.write(f"**Author:** {msg['author']}")
                        st.write(f"**Score:** {msg['score']}")
                    with col2:
                        st.write(f"**Partition:** {msg['partition']}")
                        st.write(f"**Offset:** {msg['offset']}")
                    with col3:
                        st.write(f"**Source:** {msg['source']}")
                        st.write(f"**Count:** #{msg['count']}")
                    
            elif msg.get("type") == "error":
                st.error(msg["message"])
            elif msg.get("type") == "info":
                st.info(msg["message"])
    else:
        if st.session_state.running:
            st.info("🕓 Waiting for messages... Make sure Producer is running and publishing to your subscribed topics.")
        else:
            st.info("👆 Start the consumer to see live messages from Kafka topics")

# Auto-refresh while running
if st.session_state.running:
    time.sleep(UI_REFRESH_INTERVAL)
    st.rerun()

# ============================================================
# FOOTER
# ============================================================
st.divider()
st.caption(f"Node 3: Consumer | User: {username} | Broker: {BROKER}")
