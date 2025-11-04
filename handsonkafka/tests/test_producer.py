import sys
import os
import unittest
import json
from unittest.mock import MagicMock, patch

# Add the parent directory to the Python path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.producer import UserEventProducer
from src.schema_client import SchemaRegistryManager
from examples.generate_events import (
    generate_registration_event,
    generate_login_event,
    generate_profile_update_event
)

class TestProducer(unittest.TestCase):
    """
    Test cases for the UserEventProducer class.
    """
    
    def setUp(self):
        """
        Set up the test environment.
        """
        # Create a mock for the SerializingProducer
        self.mock_producer = MagicMock()
        
        # Patch the _create_producer method to return our mock
        with patch.object(UserEventProducer, '_create_producer', return_value=self.mock_producer):
            self.producer = UserEventProducer()
        
        self.schema_manager = SchemaRegistryManager()
        
        # Load schemas
        self.registration_schema = self.schema_manager.load_schema_from_file("user_registration.json")
        self.login_schema = self.schema_manager.load_schema_from_file("user_login.json")
        self.profile_update_schema = self.schema_manager.load_schema_from_file("user_profile_update.json")
    
    def test_registration_event_schema(self):
        """
        Test that a registration event conforms to the schema.
        """
        # Generate a registration event
        event = generate_registration_event()
        
        # Validate the event against the schema
        is_valid = self.schema_manager.validate_message(event, self.registration_schema)
        
        self.assertTrue(is_valid, "Registration event should conform to the schema")
    
    def test_login_event_schema(self):
        """
        Test that a login event conforms to the schema.
        """
        # Generate a login event
        event = generate_login_event("user123")
        
        # Validate the event against the schema
        is_valid = self.schema_manager.validate_message(event, self.login_schema)
        
        self.assertTrue(is_valid, "Login event should conform to the schema")
    
    def test_profile_update_event_schema(self):
        """
        Test that a profile update event conforms to the schema.
        """
        # Generate a profile update event
        event = generate_profile_update_event("user123")
        
        # Validate the event against the schema
        is_valid = self.schema_manager.validate_message(event, self.profile_update_schema)
        
        self.assertTrue(is_valid, "Profile update event should conform to the schema")
    
    def test_invalid_registration_event(self):
        """
        Test that an invalid registration event fails schema validation.
        """
        # Generate a registration event with missing required fields
        event = generate_registration_event()
        del event['email']  # Remove a required field
        
        # Validate the event against the schema
        is_valid = self.schema_manager.validate_message(event, self.registration_schema)
        
        self.assertFalse(is_valid, "Invalid registration event should fail schema validation")
    
    def test_invalid_login_event(self):
        """
        Test that an invalid login event fails schema validation.
        """
        # Generate a login event with an invalid field
        event = generate_login_event("user123")
        event['login_success'] = "yes"  # Should be a boolean
        
        # Validate the event against the schema
        is_valid = self.schema_manager.validate_message(event, self.login_schema)
        
        self.assertFalse(is_valid, "Invalid login event should fail schema validation")
    
    def test_invalid_profile_update_event(self):
        """
        Test that an invalid profile update event fails schema validation.
        """
        # Generate a profile update event with an invalid field
        event = generate_profile_update_event("user123")
        event['updated_fields'] = "display_name"  # Should be an array
        
        # Validate the event against the schema
        is_valid = self.schema_manager.validate_message(event, self.profile_update_schema)
        
        self.assertFalse(is_valid, "Invalid profile update event should fail schema validation")

if __name__ == "__main__":
    unittest.main()