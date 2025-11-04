import json
import os
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer, JSONDeserializer
from jsonschema import validate

from src.config import SCHEMA_REGISTRY_URL, SCHEMA_PATH

class SchemaRegistryManager:
    """
    A class to manage interactions with the Schema Registry.
    """
    
    def __init__(self):
        """
        Initialize the Schema Registry client.
        """
        self.client = SchemaRegistryClient({'url': SCHEMA_REGISTRY_URL})
        self.schemas = {}
        self.serializers = {}
        self.deserializers = {}
    
    def load_schema_from_file(self, schema_file):
        """
        Load a JSON schema from a file.
        
        Args:
            schema_file (str): The name of the schema file.
            
        Returns:
            dict: The loaded schema.
        """
        schema_path = os.path.join(SCHEMA_PATH, schema_file)
        with open(schema_path, 'r') as f:
            return json.load(f)
    
    def register_schema(self, topic, schema):
        """
        Register a schema with the Schema Registry.
        
        Args:
            topic (str): The topic name.
            schema (dict): The schema to register.
            
        Returns:
            int: The schema ID.
        """
        subject = f"{topic}-value"
        schema_str = json.dumps(schema)
        
        try:
            schema_id = self.client.register_schema(subject, schema_str)
            print(f"Schema registered with ID: {schema_id}")
            return schema_id
        except Exception as e:
            print(f"Error registering schema: {e}")
            raise
    
    def get_schema(self, topic):
        """
        Get a schema from the Schema Registry.
        
        Args:
            topic (str): The topic name.
            
        Returns:
            dict: The schema.
        """
        subject = f"{topic}-value"
        
        try:
            schema = self.client.get_latest_version(subject)
            return json.loads(schema.schema.schema_str)
        except Exception as e:
            print(f"Error getting schema: {e}")
            raise
    
    def create_serializer(self, schema):
        """
        Create a JSON serializer for a schema.
        
        Args:
            schema (dict): The schema to use.
            
        Returns:
            JSONSerializer: The serializer.
        """
        # Convert the schema dictionary to a JSON string
        schema_str = json.dumps(schema)
        return JSONSerializer(schema_str, self.client)
    
    def create_deserializer(self, schema=None):
        """
        Create a JSON deserializer.
        
        Args:
            schema (dict, optional): The schema to use. If None, a schema-less deserializer is created.
            
        Returns:
            JSONDeserializer: The deserializer.
        """
        if schema:
            # Convert the schema dictionary to a JSON string
            schema_str = json.dumps(schema)
            return JSONDeserializer(schema_str)
        else:
            # Create a generic schema for any JSON object
            generic_schema = {
                "type": "object",
                "additionalProperties": True
            }
            schema_str = json.dumps(generic_schema)
            return JSONDeserializer(schema_str)
    
    def validate_message(self, message, schema):
        """
        Validate a message against a schema.
        
        Args:
            message (dict): The message to validate.
            schema (dict): The schema to validate against.
            
        Returns:
            bool: True if valid, False otherwise.
        """
        try:
            validate(instance=message, schema=schema)
            return True
        except Exception as e:
            print(f"Validation error: {e}")
            return False