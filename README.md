# 🚀 Dynamic Content Streaming System using Apache Kafka
This project aims to simulate a dynamic Kafka-based content streaming system where topics can be created, updated, or deactivated in real time. The system should automatically recognize new topic creation requests, manage them through Kafka’s Admin API, and allow consumers to dynamically subscribe from active streams.

##Team Roles:

- Node 1: Producer

- Node 2: Kafka Broker

- Node 3: Dynamic Multi-User Consumer

- Node 4: Admin + Database & Monitoring UI

## 🧠 Project Overview

In modern data pipelines, topics and content streams evolve dynamically. Static Kafka configurations require manual topic creation and consumer setup, which limits scalability.

This project implements a dynamic, real-time streaming platform where:

✔ New topics can be created and approved dynamically
✔ Consumers subscribe/unsubscribe to topics in real time
✔ Producers auto-detect and publish to newly activated topics
✔ All metadata is centrally managed in a database
✔ Multiple users receive live streams independently

## 🏗️ System Architecture
          +--------------------+
          |   Admin + DB (N4)  |
          | Topics + Subscriptions
          +---------+----------+
                    | REST API
                    v
+---------+   Kafka Broker   +-------------+
| Node 1  |  (Node 2)        | Node 3      |
|Producer +------------------>Consumers    |
|Threads  |   Messages       |Multi-User   |
+---------+                  +-------------+

## 🧱 Components (Nodes)

### Node 4 — Admin + Database (Control & Monitoring Layer)

This node acts as the command center for topic lifecycle and user subscriptions.

✅ Features:

- Approve / Reject / Activate / Deactivate topics

- View list of live/active topics

- Track which user is subscribed to which topic

- Provides APIs for Producers and Consumers

- Uses SQLite / MySQL as metadata store

⚙️ Setup & Run
# Install dependencies
pip install -r requirements.txt

# Initialize database
python3 db_setup.py

# Start the Admin Server
python3 app.py


Open UI in browser:

http://<Node4_IP>:5000

### Node 2 — Kafka Broker (Streaming Backbone)

The broker handles message routing between Producers and Consumers.

✅ Features:

Stores and delivers messages reliably

Hosts dynamically created topics

Prevents accidental topic creation

Works closely with the Admin metadata

🛠️ Required Server Config:

Edit server.properties:

auto.create.topics.enable = false
listeners=PLAINTEXT://0.0.0.0:9092

▶ Start Commands:
zookeeper-server-start.sh config/zookeeper.properties
kafka-server-start.sh config/server.properties

Node 1 — Multi-Threaded Kafka Producer

This node dynamically streams Reddit content (or mock data) to active topics.

🧵 Threads Used:
Thread	Purpose
Topic Watcher	Detects newly approved topics → creates topics in Kafka
Publisher	Sends queued messages to Kafka topics
Reddit Listener	Fetches real-time / mock posts for each active topic
▶ Run:
python3 producer.py

### Node 3 — Dynamic Multi-User Consumer (Your Component)

This consumer supports multiple users.
Each user can:

✔ View currently active topics
✔ Subscribe to selected topics
✔ Unsubscribe at any time
✔ Receive real-time messages independently

✅ Key Features:

Separate user state using Kafka Consumer Groups

Live topic subscription updates (no restart needed)

Auto-refresh message UI

Admin DB subscription sync

▶ Run the UI Consumer:
streamlit run consumer_app.py

🖥️ UI Interaction:

Enter your username

Select topics to subscribe

Click Start Consumer

View live streaming messages
