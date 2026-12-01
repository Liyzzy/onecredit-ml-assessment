import json
from pathlib import Path
from datetime import datetime, timezone, timedelta

FEED_FILE = Path("data/feed.jsonl")

def main() -> None:
    total_lines = 0
    bad_json_lines = 0

    with FEED_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            total_lines += 1

            try:
                json.loads(line)
            except json.JSONDecodeError:
                bad_json_lines = bad_json_lines + 1
                preview = line[:80]
                print("Bad JSON at line", total_lines, ":", preview)

    print("")
    print("Total lines:", total_lines)
    print("Bad JSON lines:", bad_json_lines)

def add_count(counts, key):
    if key in counts:
        counts[key] = counts[key] + 1
    else:
        counts[key] = 1

def check_fields():
    not_a_dict = 0
    event_types = {}
    missing_fields = {}

    with FEED_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue

            if not isinstance(record, dict):
                not_a_dict = not_a_dict + 1
                print("Not a dict:", record)
                continue

            event_type = record.get("type")
            add_count(event_types, str(event_type))

            for field in ["type", "registrationNumber", "updatedAt", "data"]:
                value = record.get(field)
                if value is None or value == "":
                    add_count(missing_fields, "top." + field)

            data = record.get("data")
            if isinstance(data, dict):
                for field in ["companyName", "natureOfBusiness", "industry", "state"]:
                    value = data.get(field)
                    if value is None or value == "":
                        add_count(missing_fields, "data." + field)
            else:
                add_count(missing_fields, "data_is_not_a_dict")

    print("")
    print("Not a dict lines:", not_a_dict)
    print("=== EVENT TYPES ===", event_types)
    print("=== MISSING FIELDS ===", missing_fields)

def check_order_and_text():
    seen_lines = set()
    exact_duplicates = 0

    latest_time_by_company = {}
    out_of_order_count = 0
    bad_date_count = 0
    missing_tz_count = 0

    unique_states = set()
    other_events = []

    with FEED_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            clean_line = line.strip()
            if clean_line in seen_lines:
                exact_duplicates = exact_duplicates + 1
            else:
                seen_lines.add(clean_line)

            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue

            if not isinstance(record, dict):
                continue

            # Save any event that is NOT a "company-upserted"
            event_type = record.get("type")
            if event_type != "company-upserted":
                other_events.append(record)

            # To check if updatedAt timestamps arrive out of order
            reg = record.get("registrationNumber")
            updated_at_text = record.get("updatedAt")
            if reg and isinstance(updated_at_text, str):
                try:
                    event_time = datetime.fromisoformat(updated_at_text)
                    if event_time.tzinfo is None:
                        missing_tz_count = missing_tz_count + 1
                        malaysia_tz = timezone(timedelta(hours=8))
                        event_time = event_time.replace(tzinfo=malaysia_tz)
                except ValueError:
                    bad_date_count = bad_date_count + 1
                    print("Bad updatedAt:", updated_at_text)
                    event_time = None

                if event_time is not None:
                    if reg in latest_time_by_company:
                        previous_time = latest_time_by_company[reg]
                        if event_time < previous_time:
                            out_of_order_count = out_of_order_count + 1
                        else:
                            latest_time_by_company[reg] = event_time
                    else:
                        latest_time_by_company[reg] = event_time

            # collect all unique state spellings
            data = record.get("data")
            if isinstance(data, dict):
                state = data.get("state")
                if isinstance(state, str):
                    unique_states.add(state)

    print("")
    print("=== DUPLICATES & ORDER ===")
    print("Exact duplicate lines:", exact_duplicates)
    print("Unique companies seen:", len(latest_time_by_company))
    print("Out-of-order timestamps:", out_of_order_count)
    print("Bad updatedAt dates:", bad_date_count)
    print("Missing timezone dates:", missing_tz_count)

    print("")
    print("=== OTHER EVENT TYPES (first 3) ===")
    for item in other_events[:3]:
        print(" ", item)

    print("")
    print("=== ALL STATE SPELLINGS ===")
    for s in sorted(unique_states):
        print(" ", repr(s))


if __name__ == "__main__":
    main()
    check_fields()
    check_order_and_text()