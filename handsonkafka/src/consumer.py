import json
from confluent_kafka import DeserializingConsumer
from confluent_kafka.serialization import StringDeserializer

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    USER_REGISTRATION_TOPIC,
    USER_LOGIN_TOPIC,
    USER_PROFILE_UPDATE_TOPIC
)
from src.schema_client import SchemaRegistryManager

class UserEventConsumer:
    """
    A class to consume user events from Kafka.
    """
    
    def __init__(self, topics=None, group_id="user-events-consumer"):
        """
        Initialize the consumer with the Schema Registry manager.
        
        Args:
            topics (list, optional): List of topics to consume from. Defaults to all user event topics.
            group_id (str, optional): Consumer group ID. Defaults to "user-events-consumer".
        """
        self.schema_manager = SchemaRegistryManager()
        
        # Set topics to consume from
        self.topics = topics or [
            USER_REGISTRATION_TOPIC,
            USER_LOGIN_TOPIC,
            USER_PROFILE_UPDATE_TOPIC
        ]
        
        # Set consumer group ID
        self.group_id = group_id
        
        # Load schemas
        self.registration_schema = self.schema_manager.load_schema_from_file("user_registration.json")
        self.login_schema = self.schema_manager.load_schema_from_file("user_login.json")
        self.profile_update_schema = self.schema_manager.load_schema_from_file("user_profile_update.json")
        
        # Create deserializers - using a generic deserializer for all types
        # This works because we validate against the specific schema after deserialization
        self.json_deserializer = self.schema_manager.create_deserializer()
        
        # Initialize Kafka consumer
        self.consumer = self._create_consumer()
        
        # Subscribe to topics
        self.consumer.subscribe(self.topics)
    
    def _create_consumer(self):
        """
        Create a Kafka consumer with the appropriate deserializers.
        
        Returns:
            DeserializingConsumer: The Kafka consumer.
        """
        consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'key.deserializer': StringDeserializer('utf_8'),
            'value.deserializer': self.json_deserializer,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest'
        }
        return DeserializingConsumer(consumer_config)
    
    def process_event(self, event, topic):
        """
        Process different event types based on the topic.
        
        Args:
            event (dict): The event to process.
            topic (str): The topic the event was consumed from.
        """
        event_type = event.get('event_type')
        
        if topic == USER_REGISTRATION_TOPIC or event_type == 'user_registration':
            self._process_registration_event(event)
        elif topic == USER_LOGIN_TOPIC or event_type == 'user_login':
            self._process_login_event(event)
        elif topic == USER_PROFILE_UPDATE_TOPIC or event_type == 'profile_update':
            self._process_profile_update_event(event)
        else:
            print(f"Unknown event type: {event_type} from topic {topic}")
    
    def _process_registration_event(self, event):
        """
        Process a user registration event.
        
        Args:
            event (dict): The event to process.
        """
        # Validate the event against the schema
        if not self.schema_manager.validate_message(event, self.registration_schema):
            print("Event validation failed")
            return
        
        print(f"Processing registration event: User {event.get('username')} registered with email {event.get('email')}")
        # Add your business logic here
    
    def _process_login_event(self, event):
        """
        Process a user login event.
        
        Args:
            event (dict): The event to process.
        """
        # Validate the event against the schema
        if not self.schema_manager.validate_message(event, self.login_schema):
            print("Event validation failed")
            return
        
        status = "successful" if event.get('login_success') else "failed"
        print(f"Processing login event: User {event.get('user_id')} {status} login via {event.get('login_method', 'unknown')}")
        # Add your business logic here
    
    def _process_profile_update_event(self, event):
        """
        Process a profile update event.
        
        Args:
            event (dict): The event to process.
        """
        # Validate the event against the schema
        if not self.schema_manager.validate_message(event, self.profile_update_schema):
            print("Event validation failed")
            return
        
        fields = ", ".join(event.get('updated_fields', []))
        print(f"Processing profile update event: User {event.get('user_id')} updated {fields}")
        # Add your business logic here
    
    def consume_events(self, timeout=1.0):
        """
        Consume events from Kafka.
        
        Args:
            timeout (float, optional): Timeout for polling. Defaults to 1.0.
        """
        try:
            print("Waiting for messages. If topics don't exist yet, run the producer first to create them.")
            print("Press Ctrl+C to exit.")
            
            while True:
                try:
                    # Poll for messages
                    msg = self.consumer.poll(timeout)
                    
                    if msg is None:
                        continue
                    
                    if msg.error():
                        from confluent_kafka import KafkaException, KafkaError
                        
                        # Handle specific error cases
                        if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                            print(f"Warning: {msg.error()}. Make sure the topics exist or run the producer first.")
                            # Sleep a bit before trying again
                            import time
                            time.sleep(5)
                            continue
                        else:
                            print(f"Consumer error: {msg.error()}")
                            continue
                    
                    # Process the message
                    topic = msg.topic()
                    key = None
                    if msg.key():
                        # Check if key is already a string or needs to be decoded
                        if isinstance(msg.key(), str):
                            key = msg.key()
                        else:
                            try:
                                key = msg.key().decode('utf-8')
                            except (AttributeError, UnicodeDecodeError):
                                key = str(msg.key())
                    value = msg.value()
                    
                    print(f"Received message: Topic={topic}, Key={key}")
                    self.process_event(value, topic)
                    
                except Exception as e:
                    print(f"Error while consuming messages: {e}")
                    import time
                    time.sleep(1)
                
        except KeyboardInterrupt:
            print("Consumer stopped by user")
        finally:
            # Close the consumer
            self.consumer.close()