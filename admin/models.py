# models.py
# Defines the database structure (tables) for Node 4 – Admin Client
from flask_sqlalchemy import SQLAlchemy
from datetime import datetime
# This lets Flask interact with the SQLite database easily
db = SQLAlchemy()

class Topic(db.Model):
    # Primary Key → unique ID for each topic
    id = db.Column(db.Integer, primary_key=True)
    topic_name = db.Column(db.String(200), unique=True, nullable=False)
    status = db.Column(db.String(20), nullable=False, default="pending")
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    def __repr__(self):
        return f"<Topic {self.topic_name} ({self.status})>"

class UserSubscription(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    user_name = db.Column(db.String(100))
    topic_name = db.Column(db.String(200))
    # Timestamp of when the subscription was made
    subscribed_at = db.Column(db.DateTime, default=datetime.utcnow)

    def __repr__(self):
        return f"<Subscription {self.user_name} -> {self.topic_name}>"
