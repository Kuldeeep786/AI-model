import sys
import os
import time

# Add the parent directory to the Python path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.producer import UserEventProducer
from examples.generate_events import generate_user_events

def main():
    """
    Main function to produce user events to Kafka.
    """
    # Initialize the producer
    producer = UserEventProducer()
    
    # Generate events for 5 users
    events = generate_user_events(5)
    
    # Produce each event to Kafka
    for event in events:
        event_type = event.get('event_type')
        
        if event_type == 'user_registration':
            success = producer.produce_registration_event(event)
            if success:
                print(f"Produced registration event for user {event['user_id']}")
            else:
                print(f"Failed to produce registration event for user {event['user_id']}")
        
        elif event_type == 'user_login':
            success = producer.produce_login_event(event)
            if success:
                print(f"Produced login event for user {event['user_id']}")
            else:
                print(f"Failed to produce login event for user {event['user_id']}")
        
        elif event_type == 'profile_update':
            success = producer.produce_profile_update_event(event)
            if success:
                print(f"Produced profile update event for user {event['user_id']}")
            else:
                print(f"Failed to produce profile update event for user {event['user_id']}")
        
        # Add a small delay between messages
        time.sleep(0.5)
    
    print(f"Produced {len(events)} events to Kafka")

if __name__ == "__main__":
    main()