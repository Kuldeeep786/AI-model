# Kafka Hands-on Application: User Events with Schema Registry

## Architecture Overview

This application demonstrates how to use Kafka with JSON serialization/deserialization and Schema Registry for user events data. The application will consist of the following components:

```mermaid
graph TD
    A[Producer] -->|Serialized JSON Events| B[Kafka Broker]
    B --> C[Consumer]
    A <-->|Schema Validation| D[Schema Registry]
    C <-->|Schema Validation| D
    E[User Events Generator] --> A
```

## Components

### 1. Kafka Broker
- Message broker that will store and distribute user event messages
- Configured with appropriate topics for different user event types

### 2. Schema Registry
- Stores and validates JSON schemas for user events
- Ensures data compatibility and evolution
- Provides centralized schema management

### 3. Producer Application
- Python application that generates and sends user events to Kafka
- Serializes JSON data according to the defined schemas
- Validates messages against the schema registry before sending

### 4. Consumer Application
- Python application that consumes user events from Kafka
- Deserializes JSON data using schemas from the registry
- Processes different types of user events

### 5. User Events Generator
- Utility to generate sample user events for testing
- Creates realistic data for registrations, logins, and profile updates

## Data Models

### User Registration Event
```json
{
  "event_type": "user_registration",
  "timestamp": "2023-09-23T10:30:00Z",
  "user_id": "12345",
  "email": "user@example.com",
  "username": "newuser123",
  "registration_source": "web",
  "metadata": {
    "ip_address": "192.168.1.1",
    "user_agent": "Mozilla/5.0..."
  }
}
```

### User Login Event
```json
{
  "event_type": "user_login",
  "timestamp": "2023-09-23T14:45:00Z",
  "user_id": "12345",
  "login_success": true,
  "login_method": "password",
  "metadata": {
    "ip_address": "192.168.1.1",
    "user_agent": "Mozilla/5.0...",
    "session_id": "sess_123456"
  }
}
```

### User Profile Update Event
```json
{
  "event_type": "profile_update",
  "timestamp": "2023-09-23T15:30:00Z",
  "user_id": "12345",
  "updated_fields": ["display_name", "avatar"],
  "previous_values": {
    "display_name": "Old Name",
    "avatar": "old_avatar.jpg"
  },
  "new_values": {
    "display_name": "New Name",
    "avatar": "new_avatar.jpg"
  },
  "metadata": {
    "ip_address": "192.168.1.1",
    "user_agent": "Mozilla/5.0..."
  }
}
```

## Directory Structure

```
/my/handsonkafka/
├── README.md
├── requirements.txt
├── docker-compose.yml
├── schemas/
│   ├── user_registration.json
│   ├── user_login.json
│   └── user_profile_update.json
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── producer.py
│   ├── consumer.py
│   └── schema_client.py
├── examples/
│   ├── generate_events.py
│   ├── produce_events.py
│   └── consume_events.py
└── tests/
    ├── __init__.py
    ├── test_producer.py
    └── test_consumer.py
```

## Implementation Plan

1. Set up the environment with Docker Compose
   - Kafka broker
   - Zookeeper
   - Schema Registry

2. Define JSON schemas for user events
   - Create schema files for each event type
   - Register schemas with the Schema Registry

3. Implement the producer
   - Connect to Kafka and Schema Registry
   - Serialize and validate user events
   - Send events to appropriate topics

4. Implement the consumer
   - Connect to Kafka and Schema Registry
   - Consume and deserialize events
   - Process different event types

5. Create example scripts
   - Generate sample user events
   - Demonstrate producer and consumer usage

6. Write tests
   - Validate schema compatibility
   - Test producer and consumer functionality

## Technologies

- Python 3.8+
- confluent-kafka-python
- JSON Schema
- Docker and Docker Compose
- Confluent Platform (Kafka, Schema Registry)