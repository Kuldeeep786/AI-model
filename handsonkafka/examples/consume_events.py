import sys
import os
import argparse

# Add the parent directory to the Python path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.consumer import UserEventConsumer
from src.config import USER_REGISTRATION_TOPIC, USER_LOGIN_TOPIC, USER_PROFILE_UPDATE_TOPIC

def parse_args():
    """
    Parse command line arguments.
    
    Returns:
        argparse.Namespace: The parsed arguments.
    """
    parser = argparse.ArgumentParser(description='Consume user events from Kafka')
    
    parser.add_argument('--topics', nargs='+', 
                        help='Topics to consume from (space-separated)')
    
    parser.add_argument('--group-id', default='user-events-consumer',
                        help='Consumer group ID')
    
    return parser.parse_args()

def main():
    """
    Main function to consume user events from Kafka.
    """
    # Parse command line arguments
    args = parse_args()
    
    # Set topics to consume from
    topics = args.topics
    
    if topics:
        print(f"Consuming from topics: {', '.join(topics)}")
    else:
        topics = [USER_REGISTRATION_TOPIC, USER_LOGIN_TOPIC, USER_PROFILE_UPDATE_TOPIC]
        print(f"Consuming from all user event topics: {', '.join(topics)}")
    
    # Initialize the consumer
    consumer = UserEventConsumer(topics=topics, group_id=args.group_id)
    
    print("Starting consumer. Press Ctrl+C to exit.")
    
    # Consume events
    consumer.consume_events()

if __name__ == "__main__":
    main()