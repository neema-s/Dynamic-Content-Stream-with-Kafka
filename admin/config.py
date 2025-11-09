# config.py

import os
# Always use absolute path
# This helps us store and locate files consistently, regardless of where the app runs.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "topics.db")
HOST = "0.0.0.0"
#Makes Flask accessible from other devices in the same network.
PORT = 5000
#Port number for the admin web app.
DEBUG = True
# Enables live reload and debug messages for development.
