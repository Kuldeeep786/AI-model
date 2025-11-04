import os
from dotenv import load_dotenv

# Load environment variables from .env file if it exists
load_dotenv()

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")

# Topics
USER_REGISTRATION_TOPIC = "user-registration-events"
USER_LOGIN_TOPIC = "user-login-events"
USER_PROFILE_UPDATE_TOPIC = "user-profile-update-events"

# Schema paths
SCHEMA_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "schemas")