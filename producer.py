
import json
import time
import random
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

# Kafka configuration
TOPIC = "campus-events"
BOOTSTRAP_SERVERS = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

# Departments and event types
departments = [
    "Computer Science",
    "Mathematics",
    "Physics"
]

event_types = [
    "check-in",
    "open-course"
]

# Generate 100 synthetic events
base = datetime.now(timezone.utc).replace(microsecond=0)

events = []

for i in range(1, 101):
    student = f"S{random.randint(100, 599)}"
    department = random.choice(departments)
    event_type = random.choice(event_types)

    # Event times with some out-of-order timestamps
    seconds = random.randint(0, 600)

    events.append(
        (student, event_type, department, seconds)
    )

# Shuffle events to simulate out-of-order arrival
random.shuffle(events)

try:
    for event_id, (student, event_type, department, seconds) in enumerate(events, 1):

        event_time = base + timedelta(seconds=seconds)

        event = {
            "eventId": event_id,
            "studentId": student,
            "eventType": event_type,
            "department": department,
            "eventTime": event_time.isoformat()
        }

        producer.send(TOPIC, value=event)

        print(
            f"Sent event {event_id}/100: "
            f"{event}"
        )

        time.sleep(0.1)

    producer.flush()

finally:
    producer.close()

print("\nAll 100 events sent successfully!")
