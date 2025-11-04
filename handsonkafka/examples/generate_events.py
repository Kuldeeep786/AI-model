import json
import uuid
import random
import datetime
from faker import Faker

# Initialize Faker for generating fake data
fake = Faker()

def generate_user_id():
    """
    Generate a random user ID.
    
    Returns:
        str: A random UUID.
    """
    return str(uuid.uuid4())

def generate_registration_event(user_id=None):
    """
    Generate a user registration event.
    
    Args:
        user_id (str, optional): The user ID. If None, a new one is generated.
        
    Returns:
        dict: A user registration event.
    """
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
    """
    Generate a user login event.
    
    Args:
        user_id (str): The user ID.
        
    Returns:
        dict: A user login event.
    """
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
    """
    Generate a user profile update event.
    
    Args:
        user_id (str): The user ID.
        
    Returns:
        dict: A user profile update event.
    """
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

def generate_user_events(num_users=5):
    """
    Generate a set of user events for multiple users.
    
    Args:
        num_users (int, optional): The number of users to generate events for. Defaults to 5.
        
    Returns:
        list: A list of user events.
    """
    events = []
    
    for _ in range(num_users):
        # Generate a user ID
        user_id = generate_user_id()
        
        # Generate a registration event
        registration_event = generate_registration_event(user_id)
        events.append(registration_event)
        
        # Generate 1-3 login events
        for _ in range(random.randint(1, 3)):
            login_event = generate_login_event(user_id)
            events.append(login_event)
        
        # Generate 0-2 profile update events
        for _ in range(random.randint(0, 2)):
            profile_update_event = generate_profile_update_event(user_id)
            events.append(profile_update_event)
    
    return events

if __name__ == "__main__":
    # Generate events for 5 users
    events = generate_user_events(5)
    
    # Print the events
    for event in events:
        print(json.dumps(event, indent=2))
        print("-" * 80)
    
    print(f"Generated {len(events)} events for 5 users")