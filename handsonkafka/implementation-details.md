# Implementation Details for Kafka User Events Application

This document provides detailed implementation guidance for the Kafka hands-on application with JSON schema validation for user events.

## Docker Compose Configuration

Below is the docker-compose.yml configuration that sets up Kafka, Zookeeper, and Schema Registry:

```yaml
version: '3'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.3.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"
    healthcheck:
      test: ["CMD", "bash", "-c", "echo ruok | nc localhost 2181"]
      interval: 10s
      timeout: 5s
      retries: 5

  kafka:
    image: confluentinc/cp-kafka:7.3.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    healthcheck:
      test: ["CMD", "kafka-topics", "--bootstrap-server", "localhost:9092", "--list"]
      interval: 10s
      timeout: 5s
      retries: 5

  schema-registry:
    image: confluentinc/cp-schema-registry:7.3.0
    container_name: schema-registry
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:9092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8081/subjects"]
      interval: 10s
      timeout: 5s
      retries: 5

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
      - schema-registry
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
```

## Python Requirements

Create a requirements.txt file with the following dependencies:

```
confluent-kafka==2.2.0
jsonschema==4.17.3
fastavro==1.7.3
python-dotenv==1.0.0
faker==18.13.0  # For generating sample data
```

## JSON Schema Definitions

### User Registration Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "User Registration Event",
  "type": "object",
  "required": ["event_type", "timestamp", "user_id", "email", "username"],
  "properties": {
    "event_type": {
      "type": "string",
      "enum": ["user_registration"]
    },
    "timestamp": {
      "type": "string",
      "format": "date-time"
    },
    "user_id": {
      "type": "string"
    },
    "email": {
      "type": "string",
      "format": "email"
    },
    "username": {
      "type": "string",
      "minLength": 3,
      "maxLength": 50
    },
    "registration_source": {
      "type": "string",
      "enum": ["web", "mobile", "api", "oauth"]
    },
    "metadata": {
      "type": "object",
      "properties": {
        "ip_address": {
          "type": "string"
        },
        "user_agent": {
          "type": "string"
        }
      }
    }
  }
}
```

### User Login Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "User Login Event",
  "type": "object",
  "required": ["event_type", "timestamp", "user_id", "login_success"],
  "properties": {
    "event_type": {
      "type": "string",
      "enum": ["user_login"]
    },
    "timestamp": {
      "type": "string",
      "format": "date-time"
    },
    "user_id": {
      "type": "string"
    },
    "login_success": {
      "type": "boolean"
    },
    "login_method": {
      "type": "string",
      "enum": ["password", "oauth", "sso", "2fa", "magic_link"]
    },
    "metadata": {
      "type": "object",
      "properties": {
        "ip_address": {
          "type": "string"
        },
        "user_agent": {
          "type": "string"
        },
        "session_id": {
          "type": "string"
        }
      }
    }
  }
}
```

### User Profile Update Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "User Profile Update Event",
  "type": "object",
  "required": ["event_type", "timestamp", "user_id", "updated_fields"],
  "properties": {
    "event_type": {
      "type": "string",
      "enum": ["profile_update"]
    },
    "timestamp": {
      "type": "string",
      "format": "date-time"
    },
    "user_id": {
      "type": "string"
    },
    "updated_fields": {
      "type": "array",
      "items": {
        "type": "string"
      }
    },
    "previous_values": {
      "type": "object",
      "additionalProperties": true
    },
    "new_values": {
      "type": "object",
      "additionalProperties": true
    },
    "metadata": {
      "type": "object",
      "properties": {
        "ip_address": {
          "type": "string"
        },
        "user_agent": {
          "type": "string"
        }
      }
    }
  }
}
```

## Configuration File

Create a config.py file with the following content:

```python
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
```

## Producer Implementation

Here's a basic structure for the producer.py file:

```python
import json
import uuid
import datetime
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import StringSerializer
from jsonschema import validate

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    SCHEMA_REGISTRY_URL,
    USER_REGISTRATION_TOPIC,
    USER_LOGIN_TOPIC,
    USER_PROFILE_UPDATE_TOPIC,
    SCHEMA_PATH,
)

class UserEventProducer:
    def __init__(self):
        # Initialize Schema Registry client
        self.schema_registry_client = SchemaRegistryClient({'url': SCHEMA_REGISTRY_URL})
        
        # Load schemas
        self.load_schemas()
        
        # Create serializers for each event type
        self.create_serializers()
        
        # Initialize Kafka producer
        self.producer = self.create_producer()
    
    def load_schemas(self):
        # Load JSON schemas from files
        with open(f"{SCHEMA_PATH}/user_registration.json") as f:
            self.registration_schema = json.load(f)
            
        with open(f"{SCHEMA_PATH}/user_login.json") as f:
            self.login_schema = json.load(f)
            
        with open(f"{SCHEMA_PATH}/user_profile_update.json") as f:
            self.profile_update_schema = json.load(f)
    
    def create_serializers(self):
        # Create JSON serializers for each event type
        self.registration_serializer = JSONSerializer(
            self.registration_schema,
            self.schema_registry_client,
            {'use.latest.version': True}
        )
        
        self.login_serializer = JSONSerializer(
            self.login_schema,
            self.schema_registry_client,
            {'use.latest.version': True}
        )
        
        self.profile_update_serializer = JSONSerializer(
            self.profile_update_schema,
            self.schema_registry_client,
            {'use.latest.version': True}
        )
    
    def create_producer(self):
        # Create a Kafka producer with the appropriate serializers
        producer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'key.serializer': StringSerializer('utf_8'),
            # Value serializer will be set per message
        }
        return SerializingProducer(producer_config)
    
    def validate_event(self, event, schema):
        # Validate event against schema
        validate(instance=event, schema=schema)
    
    def produce_registration_event(self, event):
        # Validate and produce a registration event
        self.validate_event(event, self.registration_schema)
        
        # Set the serializer for this event type
        self.producer.value_serializer = self.registration_serializer
        
        # Produce the message
        self.producer.produce(
            topic=USER_REGISTRATION_TOPIC,
            key=event['user_id'],
            value=event,
            on_delivery=self.delivery_report
        )
        self.producer.flush()
    
    def produce_login_event(self, event):
        # Validate and produce a login event
        self.validate_event(event, self.login_schema)
        
        # Set the serializer for this event type
        self.producer.value_serializer = self.login_serializer
        
        # Produce the message
        self.producer.produce(
            topic=USER_LOGIN_TOPIC,
            key=event['user_id'],
            value=event,
            on_delivery=self.delivery_report
        )
        self.producer.flush()
    
    def produce_profile_update_event(self, event):
        # Validate and produce a profile update event
        self.validate_event(event, self.profile_update_schema)
        
        # Set the serializer for this event type
        self.producer.value_serializer = self.profile_update_serializer
        
        # Produce the message
        self.producer.produce(
            topic=USER_PROFILE_UPDATE_TOPIC,
            key=event['user_id'],
            value=event,
            on_delivery=self.delivery_report
        )
        self.producer.flush()
    
    def delivery_report(self, err, msg):
        # Callback for message delivery reports
        if err is not None:
            print(f"Message delivery failed: {err}")
        else:
            print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
```

## Consumer Implementation

Here's a basic structure for the consumer.py file:

```python
import json
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from confluent_kafka.serialization import StringDeserializer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    SCHEMA_REGISTRY_URL,
    USER_REGISTRATION_TOPIC,
    USER_LOGIN_TOPIC,
    USER_PROFILE_UPDATE_TOPIC,
)

class UserEventConsumer:
    def __init__(self, topics=None, group_id="user-events-consumer"):
        # Initialize Schema Registry client
        self.schema_registry_client = SchemaRegistryClient({'url': SCHEMA_REGISTRY_URL})
        
        # Set topics to consume from
        self.topics = topics or [
            USER_REGISTRATION_TOPIC,
            USER_LOGIN_TOPIC,
            USER_PROFILE_UPDATE_TOPIC
        ]
        
        # Set consumer group ID
        self.group_id = group_id
        
        # Create deserializers
        self.create_deserializers()
        
        # Initialize Kafka consumer
        self.consumer = self.create_consumer()
        
        # Subscribe to topics
        self.consumer.subscribe(self.topics)
    
    def create_deserializers(self):
        # Create JSON deserializers for each event type
        # We'll use a generic deserializer that returns the raw JSON
        self.json_deserializer = JSONDeserializer()
        self.string_deserializer = StringDeserializer('utf_8')
    
    def create_consumer(self):
        # Create a Kafka consumer with the appropriate deserializers
        consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'key.deserializer': self.string_deserializer,
            'value.deserializer': self.json_deserializer,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest'
        }
        return DeserializingConsumer(consumer_config)
    
    def process_event(self, event, topic):
        # Process different event types based on the topic
        event_type = event.get('event_type')
        
        if topic == USER_REGISTRATION_TOPIC or event_type == 'user_registration':
            self.process_registration_event(event)
        elif topic == USER_LOGIN_TOPIC or event_type == 'user_login':
            self.process_login_event(event)
        elif topic == USER_PROFILE_UPDATE_TOPIC or event_type == 'profile_update':
            self.process_profile_update_event(event)
        else:
            print(f"Unknown event type: {event_type} from topic {topic}")
    
    def process_registration_event(self, event):
        # Process a user registration event
        print(f"Processing registration event: User {event['username']} registered with email {event['email']}")
        # Add your business logic here
    
    def process_login_event(self, event):
        # Process a user login event
        status = "successful" if event['login_success'] else "failed"
        print(f"Processing login event: User {event['user_id']} {status} login via {event.get('login_method', 'unknown')}")
        # Add your business logic here
    
    def process_profile_update_event(self, event):
        # Process a profile update event
        fields = ", ".join(event['updated_fields'])
        print(f"Processing profile update event: User {event['user_id']} updated {fields}")
        # Add your business logic here
    
    def consume_events(self, timeout=1.0):
        # Consume events from Kafka
        try:
            while True:
                # Poll for messages
                msg = self.consumer.poll(timeout)
                
                if msg is None:
                    continue
                
                if msg.error():
                    print(f"Consumer error: {msg.error()}")
                    continue
                
                # Process the message
                topic = msg.topic()
                key = msg.key().decode('utf-8') if msg.key() else None
                value = msg.value()
                
                print(f"Received message: Topic={topic}, Key={key}")
                self.process_event(value, topic)
                
        except KeyboardInterrupt:
            pass
        finally:
            # Close the consumer
            self.consumer.close()
```

## Example Usage Script

Here's an example script to generate and produce user events:

```python
import json
import uuid
import random
import datetime
from faker import Faker
from producer import UserEventProducer

# Initialize Faker for generating fake data
fake = Faker()

def generate_user_id():
    return str(uuid.uuid4())

def generate_registration_event(user_id=None):
    user_id = user_id or generate_user_id()
    return {
        "event_type": "user_registration",
        "timestamp": datetime.datetime.now().isoformat(),
        "user_id": user_id,
        "email": fake.email(),
        "username": fake.user_name(),
        "registration_source": random.choice(["web", "mobile", "api", "oauth"]),
        "metadata": {
            "ip_address": fake.ipv4(),
            "user_agent": fake.user_agent()
        }
    }

def generate_login_event(user_id):
    return {
        "event_type": "user_login",
        "timestamp": datetime.datetime.now().isoformat(),
        "user_id": user_id,
        "login_success": random.choice([True, True, True, False]),  # 75% success rate
        "login_method": random.choice(["password", "oauth", "sso", "2fa", "magic_link"]),
        "metadata": {
            "ip_address": fake.ipv4(),
            "user_agent": fake.user_agent(),
            "session_id": str(uuid.uuid4())
        }
    }

def generate_profile_update_event(user_id):
    # Randomly choose fields to update
    fields = random.sample(["display_name", "avatar", "bio", "location", "preferences"], 
                          random.randint(1, 3))
    
    previous_values = {}
    new_values = {}
    
    for field in fields:
        if field == "display_name":
            previous_values[field] = fake.name()
            new_values[field] = fake.name()
        elif field == "avatar":
            previous_values[field] = f"avatar_{random.randint(1000, 9999)}.jpg"
            new_values[field] = f"avatar_{random.randint(1000, 9999)}.jpg"
        elif field == "bio":
            previous_values[field] = fake.text(max_nb_chars=100)
            new_values[field] = fake.text(max_nb_chars=100)
        elif field == "location":
            previous_values[field] = fake.city()
            new_values[field] = fake.city()
        elif field == "preferences":
            previous_values[field] = {"theme": random.choice(["light", "dark"]), "notifications": random.choice([True, False])}
            new_values[field] = {"theme": random.choice(["light", "dark"]), "notifications": random.choice([True, False])}
    
    return {
        "event_type": "profile_update",
        "timestamp": datetime.datetime.now().isoformat(),
        "user_id": user_id,
        "updated_fields": fields,
        "previous_values": previous_values,
        "new_values": new_values,
        "metadata": {
            "ip_address": fake.ipv4(),
            "user_agent": fake.user_agent()
        }
    }

def main():
    # Initialize the producer
    producer = UserEventProducer()
    
    # Generate and produce events for 5 users
    for _ in range(5):
        # Generate a user ID
        user_id = generate_user_id()
        
        # Generate and produce a registration event
        registration_event = generate_registration_event(user_id)
        producer.produce_registration_event(registration_event)
        print(f"Produced registration event for user {user_id}")
        
        # Generate and produce 1-3 login events
        for _ in range(random.randint(1, 3)):
            login_event = generate_login_event(user_id)
            producer.produce_login_event(login_event)
            print(f"Produced login event for user {user_id}")
        
        # Generate and produce 0-2 profile update events
        for _ in range(random.randint(0, 2)):
            profile_update_event = generate_profile_update_event(user_id)
            producer.produce_profile_update_event(profile_update_event)
            print(f"Produced profile update event for user {user_id}")

if __name__ == "__main__":
    main()
```

## Next Steps

1. Create the directory structure as outlined in the architecture plan
2. Implement the configuration files and scripts as detailed above
3. Set up the Docker environment using the provided docker-compose.yml
4. Test the producer and consumer functionality
5. Extend the application with additional features as needed