import json
import uuid
import datetime
from confluent_kafka import SerializingProducer
from confluent_kafka.serialization import StringSerializer

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    USER_REGISTRATION_TOPIC,
    USER_LOGIN_TOPIC,
    USER_PROFILE_UPDATE_TOPIC
)
from src.schema_client import SchemaRegistryManager

class UserEventProducer:
    """
    A class to produce user events to Kafka.
    """
    
    def __init__(self):
        """
        Initialize the producer with the Schema Registry manager.
        """
        self.schema_manager = SchemaRegistryManager()
        
        # Load schemas
        self.registration_schema = self.schema_manager.load_schema_from_file("user_registration.json")
        self.login_schema = self.schema_manager.load_schema_from_file("user_login.json")
        self.profile_update_schema = self.schema_manager.load_schema_from_file("user_profile_update.json")
        
        # Create serializers
        self.registration_serializer = self.schema_manager.create_serializer(self.registration_schema)
        self.login_serializer = self.schema_manager.create_serializer(self.login_schema)
        self.profile_update_serializer = self.schema_manager.create_serializer(self.profile_update_schema)
        
        # Initialize Kafka producers (one for each event type with its own serializer)
        self.registration_producer = self._create_producer(self.registration_serializer)
        self.login_producer = self._create_producer(self.login_serializer)
        self.profile_update_producer = self._create_producer(self.profile_update_serializer)
    
    def _create_producer(self, value_serializer):
        """
        Create a Kafka producer with the appropriate serializers.
        
        Args:
            value_serializer: The serializer to use for message values.
            
        Returns:
            SerializingProducer: The Kafka producer.
        """
        producer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'key.serializer': StringSerializer('utf_8'),
            'value.serializer': value_serializer
        }
        return SerializingProducer(producer_config)
    
    def produce_registration_event(self, event):
        """
        Produce a user registration event to Kafka.
        
        Args:
            event (dict): The event to produce.
            
        Returns:
            bool: True if successful, False otherwise.
        """
        # Validate the event against the schema
        if not self.schema_manager.validate_message(event, self.registration_schema):
            print("Event validation failed")
            return False
        
        # Produce the message using the registration producer
        try:
            self.registration_producer.produce(
                topic=USER_REGISTRATION_TOPIC,
                key=event['user_id'],
                value=event,
                on_delivery=self._delivery_report
            )
            self.registration_producer.flush()
            return True
        except Exception as e:
            print(f"Error producing registration event: {e}")
            return False
    
    def produce_login_event(self, event):
        """
        Produce a user login event to Kafka.
        
        Args:
            event (dict): The event to produce.
            
        Returns:
            bool: True if successful, False otherwise.
        """
        # Validate the event against the schema
        if not self.schema_manager.validate_message(event, self.login_schema):
            print("Event validation failed")
            return False
        
        # Produce the message using the login producer
        try:
            self.login_producer.produce(
                topic=USER_LOGIN_TOPIC,
                key=event['user_id'],
                value=event,
                on_delivery=self._delivery_report
            )
            self.login_producer.flush()
            return True
        except Exception as e:
            print(f"Error producing login event: {e}")
            return False
    
    def produce_profile_update_event(self, event):
        """
        Produce a user profile update event to Kafka.
        
        Args:
            event (dict): The event to produce.
            
        Returns:
            bool: True if successful, False otherwise.
        """
        # Validate the event against the schema
        if not self.schema_manager.validate_message(event, self.profile_update_schema):
            print("Event validation failed")
            return False
        
        # Produce the message using the profile update producer
        try:
            self.profile_update_producer.produce(
                topic=USER_PROFILE_UPDATE_TOPIC,
                key=event['user_id'],
                value=event,
                on_delivery=self._delivery_report
            )
            self.profile_update_producer.flush()
            return True
        except Exception as e:
            print(f"Error producing profile update event: {e}")
            return False
    
    def _delivery_report(self, err, msg):
        """
        Callback for message delivery reports.
        
        Args:
            err: Error (if any).
            msg: Message that was delivered.
        """
        if err is not None:
            print(f"Message delivery failed: {err}")
        else:
            print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")