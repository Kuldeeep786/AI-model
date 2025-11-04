import sys
import os
import unittest
import json
from unittest.mock import MagicMock, patch

# Add the parent directory to the Python path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.consumer import UserEventConsumer
from src.config import (
    USER_REGISTRATION_TOPIC,
    USER_LOGIN_TOPIC,
    USER_PROFILE_UPDATE_TOPIC
)
from examples.generate_events import (
    generate_registration_event,
    generate_login_event,
    generate_profile_update_event
)

class TestConsumer(unittest.TestCase):
    """
    Test cases for the UserEventConsumer class.
    """
    
    def setUp(self):
        """
        Set up the test environment.
        """
        # Create a mock consumer
        self.mock_consumer = MagicMock()
        
        # Patch the _create_consumer method to return our mock
        with patch.object(UserEventConsumer, '_create_consumer', return_value=self.mock_consumer):
            self.consumer = UserEventConsumer()
    
    def test_process_registration_event(self):
        """
        Test processing a registration event.
        """
        # Generate a registration event
        event = generate_registration_event()
        
        # Process the event
        with patch.object(self.consumer.schema_manager, 'validate_message', return_value=True):
            with patch('builtins.print') as mock_print:
                self.consumer._process_registration_event(event)
                
                # Check that the event was processed
                mock_print.assert_called_with(
                    f"Processing registration event: User {event.get('username')} registered with email {event.get('email')}"
                )
    
    def test_process_login_event(self):
        """
        Test processing a login event.
        """
        # Generate a login event
        event = generate_login_event("user123")
        
        # Process the event
        with patch.object(self.consumer.schema_manager, 'validate_message', return_value=True):
            with patch('builtins.print') as mock_print:
                self.consumer._process_login_event(event)
                
                # Check that the event was processed
                status = "successful" if event.get('login_success') else "failed"
                mock_print.assert_called_with(
                    f"Processing login event: User {event.get('user_id')} {status} login via {event.get('login_method', 'unknown')}"
                )
    
    def test_process_profile_update_event(self):
        """
        Test processing a profile update event.
        """
        # Generate a profile update event
        event = generate_profile_update_event("user123")
        
        # Process the event
        with patch.object(self.consumer.schema_manager, 'validate_message', return_value=True):
            with patch('builtins.print') as mock_print:
                self.consumer._process_profile_update_event(event)
                
                # Check that the event was processed
                fields = ", ".join(event.get('updated_fields', []))
                mock_print.assert_called_with(
                    f"Processing profile update event: User {event.get('user_id')} updated {fields}"
                )
    
    def test_process_event_by_topic(self):
        """
        Test processing events based on the topic.
        """
        # Generate events
        registration_event = generate_registration_event()
        login_event = generate_login_event("user123")
        profile_update_event = generate_profile_update_event("user123")
        
        # Mock the processing methods
        self.consumer._process_registration_event = MagicMock()
        self.consumer._process_login_event = MagicMock()
        self.consumer._process_profile_update_event = MagicMock()
        
        # Process events by topic
        self.consumer.process_event(registration_event, USER_REGISTRATION_TOPIC)
        self.consumer.process_event(login_event, USER_LOGIN_TOPIC)
        self.consumer.process_event(profile_update_event, USER_PROFILE_UPDATE_TOPIC)
        
        # Check that the correct processing method was called for each event
        self.consumer._process_registration_event.assert_called_once_with(registration_event)
        self.consumer._process_login_event.assert_called_once_with(login_event)
        self.consumer._process_profile_update_event.assert_called_once_with(profile_update_event)
    
    def test_process_event_by_type(self):
        """
        Test processing events based on the event type.
        """
        # Generate events
        registration_event = generate_registration_event()
        login_event = generate_login_event("user123")
        profile_update_event = generate_profile_update_event("user123")
        
        # Mock the processing methods
        self.consumer._process_registration_event = MagicMock()
        self.consumer._process_login_event = MagicMock()
        self.consumer._process_profile_update_event = MagicMock()
        
        # Process events by type (using a different topic)
        self.consumer.process_event(registration_event, "unknown-topic")
        self.consumer.process_event(login_event, "unknown-topic")
        self.consumer.process_event(profile_update_event, "unknown-topic")
        
        # Check that the correct processing method was called for each event
        self.consumer._process_registration_event.assert_called_once_with(registration_event)
        self.consumer._process_login_event.assert_called_once_with(login_event)
        self.consumer._process_profile_update_event.assert_called_once_with(profile_update_event)

if __name__ == "__main__":
    unittest.main()