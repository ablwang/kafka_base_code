"""Structural contract for Project 2 Kafka events."""

from datetime import date


SCHEMA_VERSION = 1 # current version of the schema
ALLOWED_ACTIONS = {"INSERT", "UPDATE", "DELETE", "UPSERT"}


def validate_event_structure(event: object) -> dict:
    """Check message shape and types, without applying optional business rules."""
    if not isinstance(event, dict): # must be json object
        raise ValueError("event must be a JSON object")
    if event.get("schema_version") != SCHEMA_VERSION: #schema version must match with event_contract
        raise ValueError(f"schema_version must be {SCHEMA_VERSION}")

    event_id = event.get("event_id") #event_id must be cdc integer, or start with snapshot
    if not (isinstance(event_id, int) and not isinstance(event_id, bool)):
        if not (isinstance(event_id, str) and event_id.startswith("snapshot:")):
            raise ValueError("event_id must be an integer CDC id or snapshot:<emp_id>")

    emp_id = event.get("emp_id")
    if not isinstance(emp_id, int) or isinstance(emp_id, bool):
        raise ValueError("emp_id must be an integer")

    action = event.get("action") # must be allowed actions
    if not isinstance(action, str) or action.upper() not in ALLOWED_ACTIONS:
        raise ValueError(f"unsupported CDC action: {action}")

    # DELETE needs only its event identity and employee key. The old row values
    # are not required to perform the delete at the destination.
    if action.upper() == "DELETE": # if it is delete, just return event
        return event

    for field in ("first_name", "last_name", "city"): # other action must have names, city
        value = event.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} is required and must be a non-empty string")

    try: #dob must be able to conver to date
        date.fromisoformat(str(event["dob"]))
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("dob must be a valid ISO date") from error

    salary = event.get("salary") #salary must be integer
    if not isinstance(salary, int) or isinstance(salary, bool):
        raise ValueError("salary must be an integer")

    return event
