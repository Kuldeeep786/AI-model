# Kafka Hands-on Application: User Events with Schema Registry

This project demonstrates how to build a Kafka application that uses JSON Schema Registry for serializing and deserializing user events data. It includes a producer that generates user events, a consumer that processes these events, and a Schema Registry to validate the message formats.

## Table of Contents

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Project Structure](#project-structure)
- [Running the Application](#running-the-application)
- [Understanding Schema Registry](#understanding-schema-registry)
- [Working with User Events](#working-with-user-events)
- [Running Tests](#running-tests)
- [Extending the Application](#extending-the-application)
- [Troubleshooting](#troubleshooting)

## Overview

This application demonstrates three key concepts:

1. **Kafka Messaging**: Publishing and consuming messages using Kafka
2. **JSON Schema Validation**: Using Schema Registry to enforce message structure
3. **Event-Driven Architecture**: Processing user events in real-time

The application handles three types of user events:
- User Registration
- User Login
- User Profile Updates

Each event type has a defined JSON schema that is registered with the Schema Registry, ensuring data consistency and compatibility.

## Prerequisites

- Docker and Docker Compose
- Python 3.8 or higher
- Git (optional)

## Installation

1. Clone or download this repository:

```bash
git clone <repository-url>
cd handsonkafka
```

2. Create a Python virtual environment:

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install the required dependencies:

```bash
pip install -r requirements.txt
```

4. Start the Kafka environment using Docker Compose:

```bash
docker-compose up -d
```

This will start Zookeeper, Kafka, Schema Registry, and Kafka UI.

5. Verify that all services are running:

```bash
docker-compose ps
```

## Project Structure

```
handsonkafka/
├── README.md                 # This file
├── requirements.txt          # Python dependencies
├── docker-compose.yml        # Docker configuration
├── run_tests.py              # Script to run all tests
├── schemas/                  # JSON schema definitions
│   ├── user_registration.json
│   ├── user_login.json
│   └── user_profile_update.json
├── src/                      # Source code
│   ├── __init__.py
│   ├── config.py             # Configuration settings
│   ├── producer.py           # Kafka producer implementation
│   ├── consumer.py           # Kafka consumer implementation
│   └── schema_client.py      # Schema Registry client
├── examples/                 # Example scripts
│   ├── __init__.py
│   ├── generate_events.py    # Generate sample events
│   ├── produce_events.py     # Produce events to Kafka
│   └── consume_events.py     # Consume events from Kafka
└── tests/                    # Unit tests
    ├── __init__.py
    ├── test_producer.py
    └── test_consumer.py
```

## Running the Application

### 1. Start the Kafka Environment

If you haven't already, start the Kafka environment:

```bash
docker-compose up -d
```

### 2. Access the Kafka UI

Open your browser and navigate to:

```
http://localhost:8080
```

This will open the Kafka UI where you can monitor topics, messages, and the Schema Registry.

### 3. Generate Sample Events

To generate sample user events without sending them to Kafka:

```bash
python examples/generate_events.py
```

This will print sample events to the console.

### 4. Run the Producer

To generate and produce sample user events to Kafka:

```bash
python examples/produce_events.py
```

This will generate random user events and send them to Kafka.

### 5. Run the Consumer

To consume and process the events:

```bash
python examples/consume_events.py
```

This will start consuming messages from all user event topics.

You can also specify specific topics to consume from:

```bash
python examples/consume_events.py --topics user-registration-events user-login-events
```

## Understanding Schema Registry

### What is Schema Registry?

Schema Registry is a service that stores and manages schemas for Kafka messages. It ensures that:

1. Messages conform to a predefined structure
2. Producers and consumers use compatible schemas
3. Schema evolution is managed properly

### Benefits of Schema Registry

- **Data Quality**: Ensures all messages follow the defined schema
- **Compatibility**: Prevents breaking changes between producers and consumers
- **Documentation**: Schemas serve as documentation for message formats
- **Evolution**: Allows schemas to evolve while maintaining compatibility

### How It Works in This Application

1. Schemas are defined in JSON Schema format in the `schemas/` directory
2. When the producer starts, it registers these schemas with the Schema Registry
3. Before sending a message, the producer validates it against the schema
4. The consumer retrieves the schema from the registry to deserialize messages

## Working with User Events

### User Registration Events

Registration events capture when a new user signs up:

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

### User Login Events

Login events track user authentication attempts:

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

### User Profile Update Events

Profile update events capture changes to user profiles:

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

## Running Tests

The application includes unit tests to verify that the producer and consumer work correctly with schema validation.

To run all tests:

```bash
python run_tests.py
```

You can also run individual test files:

```bash
python -m unittest tests.test_producer
python -m unittest tests.test_consumer
```

The tests verify:
- Schema validation for valid events
- Schema validation for invalid events
- Producer functionality
- Consumer event processing

## Extending the Application

### Adding New Event Types

To add a new event type:

1. Create a new JSON schema in the `schemas/` directory
2. Update `config.py` to include the new topic
3. Add methods to the producer and consumer to handle the new event type
4. Update the example scripts to generate and process the new events

### Modifying Existing Schemas

When modifying schemas, consider compatibility:

- **Backward compatibility**: New schema can read old data
- **Forward compatibility**: Old schema can read new data
- **Full compatibility**: Both backward and forward compatible

The Schema Registry enforces compatibility rules to prevent breaking changes.

## Troubleshooting

### Common Issues

#### Connection Refused to Kafka

If you see connection errors:

1. Ensure Docker containers are running: `docker-compose ps`
2. Check Kafka logs: `docker-compose logs kafka`
3. Verify the bootstrap servers configuration in `config.py`

#### Schema Registration Failures

If schema registration fails:

1. Check Schema Registry logs: `docker-compose logs schema-registry`
2. Verify your schema is valid JSON Schema
3. Ensure the Schema Registry URL is correct in `config.py`

#### Message Serialization Errors

If you encounter serialization errors:

1. Validate your message against the schema before sending
2. Check for required fields that might be missing
3. Ensure data types match the schema (e.g., strings vs. numbers)

### Getting Help

If you encounter issues not covered here:

1. Check the Confluent Kafka Python client documentation
2. Review the Schema Registry documentation
3. Examine the Docker container logs for specific error messages