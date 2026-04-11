for raw in raw_events:
if raw.get("event_type") == "__end__":
            return
yield CohortEvent(
user_id=raw["user_id"],
event_type=raw["event_type"],