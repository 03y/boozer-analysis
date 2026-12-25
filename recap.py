import psycopg2
import psycopg2.extras
from psycopg2 import sql
import os
import json
from dotenv import load_dotenv
import pandas as pd
import time
import sys
import requests
import argparse
import math
import anthropic

# Load environment variables from .env file
load_dotenv()

# --- Configuration ---
DATABASE_URL = os.environ.get('DATABASE_URL')
GEMINI_API_KEY = os.environ.get('GEMINI_API_KEY')
GEMINI_MODEL = os.environ.get('GEMINI_MODEL', 'gemini-3.5-flash-lite')
CLAUDE_MODEL = os.environ.get('CLAUDE_MODEL', 'claude-opus-5-6')
# Default minimum seconds between the start of one classification request and the next.
REQUEST_DELAYS = {
    # 15 requests a minute. Google only shows a project's actual limit in AI Studio,
    # so this is a cautious value for the free tier.
    'gemini': 4.0,
    # Limits start in the thousands of requests a minute, far more than one-at-a-time
    # requests can reach, and the SDK backs off and retries if it is rate limited.
    'claude': 0.0,
}
CLASSIFIED_ITEMS_CACHE = 'items_classified.json'
# Timestamps are stored as UTC. Days, weeks and years are worked out in local time.
TIMEZONE = 'Europe/London'

# --- Database Functions ---

def to_local_time(unix_seconds):
    """Converts a series of unix timestamps to naive local datetimes."""
    times = pd.to_datetime(unix_seconds, unit="s", utc=True)
    return times.dt.tz_convert(TIMEZONE).dt.tz_localize(None)

def export_data():
    """Exports data from the database to pandas DataFrames."""
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL environment variable is not set")

    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    tables = {}
    for table_name in ['items', 'users', 'consumptions']:
        print(f'Exporting {table_name}... ', end='')
        query = f'SELECT * FROM {table_name}'
        if table_name == 'users':
            query = f'SELECT user_id, username, created FROM {table_name}'
        
        cur.execute(query)
        rows = cur.fetchall()
        tables[table_name] = pd.DataFrame(rows)
        print('Done!')

    cur.close()
    conn.close()
    
    # Parse dates
    tables['items']['added'] = to_local_time(tables['items']['added'])
    tables['users']['created'] = pd.to_datetime(tables['users']['created'], unit="s")
    tables['consumptions']['time'] = to_local_time(tables['consumptions']['time'])

    return tables['items'], tables['users'], tables['consumptions']

def import_recaps_to_db(recaps, year: int):
    """Imports the generated recaps into the users.recap_<year> column, creating it if needed."""
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL environment variable is not set")

    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor()

    column = sql.Identifier(f"recap_{year}")
    cur.execute(sql.SQL("ALTER TABLE users ADD COLUMN IF NOT EXISTS {} JSONB").format(column))

    for item in recaps:
        user_id = item['user_id']
        recap_data = json.dumps(item['recap'])
        
        print(f'Updating user {user_id}... ', end='')
        
        query = sql.SQL("UPDATE users SET {} = %s WHERE user_id = %s").format(column)
        cur.execute(query, (recap_data, user_id))
        
        print('Done!')

    conn.commit()
    cur.close()
    conn.close()

    print('\nImport complete!')

def import_global_recap_to_db(recap, year: int):
    """Imports the global recap into the database."""
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL environment variable is not set")

    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor()

    recap_data = json.dumps(recap)

    print(f'Updating global recap for year {year}... ', end='')

    query = """
        INSERT INTO global_recaps (year, recap)
        VALUES (%s, %s)
        ON CONFLICT (year)
        DO UPDATE SET recap = EXCLUDED.recap;
    """
    cur.execute(query, (year, recap_data))

    print('Done!')

    conn.commit()
    cur.close()
    conn.close()

# --- Classification Functions ---

def load_classified_items_cache():
    """Loads the classified items cache from a JSON file."""
    if os.path.exists(CLASSIFIED_ITEMS_CACHE):
        with open(CLASSIFIED_ITEMS_CACHE, 'r') as f:
            try:
                return json.load(f)
            except json.JSONDecodeError:
                return [] # Return empty list if file is empty or corrupt
    return [] # Return empty list if file doesn't exist

def save_classified_items_cache(cache_list):
    """Saves the classified items cache to a JSON file."""
    # Written to a temporary file first, so stopping mid-save can't corrupt the cache
    temp_path = f"{CLASSIFIED_ITEMS_CACHE}.tmp"
    with open(temp_path, 'w') as f:
        json.dump(cache_list, f, indent=2)
    os.replace(temp_path, CLASSIFIED_ITEMS_CACHE)

def get_cached_category(cache_dict, item_id):
    """Returns an item's cached category, or None if it still needs classifying."""
    entry = cache_dict.get(str(item_id), {})
    category = entry.get('category') or entry.get('classification')
    return None if category == 'error' else category

def get_classification_prompt(name):
    """Returns the prompt asking a model to classify a drink."""
    return f"Classify the type of drink this item fits into. Examples of type are [Lager, Pilsner, Stout, Weissbeir, Amber Ale, Cider, Red Wine]. You MUST only respond with your classification and no other words. The text must be capatilsed at the start 'Lager', not 'lager'. Item name: {name}"

def create_gemini_classifier():
    """Returns a function that classifies a drink name with Gemini, or None if there is no API key."""
    if not GEMINI_API_KEY:
        return None

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": GEMINI_API_KEY
    }

    def classify(name):
        data = {"contents": [{"parts": [{"text": get_classification_prompt(name)}]}]}
        response = requests.post(url, headers=headers, json=data, timeout=30)
        response.raise_for_status()
        response_json = response.json()
        if not response_json.get("candidates"):
            raise ValueError(response_json)
        return response_json["candidates"][0]["content"]["parts"][0]["text"].strip()

    return classify

def create_claude_classifier():
    """Returns a function that classifies a drink name with Claude, or None if there are no credentials."""
    client = anthropic.Anthropic(timeout=30)
    # Credentials can also come from an `ant auth login` profile, so check what the SDK found
    if not (client.api_key or client.auth_token or client.credentials):
        return None

    def classify(name):
        response = client.messages.create(
            model=CLAUDE_MODEL,
            max_tokens=2048, # Includes thinking, not just the short answer
            output_config={"effort": "low"},
            messages=[{"role": "user", "content": get_classification_prompt(name)}]
        )
        if response.stop_reason != "end_turn":
            raise ValueError(f"no usable answer (stop reason: {response.stop_reason})")
        return "".join(block.text for block in response.content if block.type == "text").strip()

    return classify

CLASSIFIERS = {
    'gemini': create_gemini_classifier,
    'claude': create_claude_classifier,
}

def classify_items(items_df, cache_list, provider='gemini', request_delay=None):
    """
    Classifies items using a generative AI model, with caching.
    request_delay is the minimum seconds between requests (default: the provider's own).
    """
    cache_dict = {str(item['item_id']): item for item in cache_list}
    if request_delay is None:
        request_delay = REQUEST_DELAYS[provider]

    classify = CLASSIFIERS[provider]()
    if classify is None:
        print(f"No {provider.capitalize()} API credentials found. Using cache and marking new items as 'uncategorised'.")

    classified_items = []
    last_request = None
    for _, item in items_df.iterrows():
        item_id = item['item_id']
        name = item['name']

        classification = get_cached_category(cache_dict, item_id)
        if classification is None and classify is None:
            classification = 'uncategorised'
        elif classification is None:
            # Respect API rate limits. Time already spent on the last request counts towards the delay.
            if last_request is not None:
                time.sleep(max(0, last_request + request_delay - time.monotonic()))
            last_request = time.monotonic()

            print(f"Classifying '{name}'...")
            try:
                classification = classify(name)
                if not classification:
                    raise ValueError("empty classification")
                print(f"Classified {name} as {classification}")
                cache_dict[str(item_id)] = {'item_id': item_id, 'name': name, 'category': classification}
                # Saved after every item, so progress is kept if the run is stopped
                save_classified_items_cache(list(cache_dict.values()))
            except Exception as e:
                # Not cached, so the item is retried on the next run
                print(f"Error processing {name}: {e}", file=sys.stderr)
                classification = "uncategorised"

        classified_items.append({
            'item_id': item_id,
            'name': name,
            'category': classification
        })

    return pd.DataFrame(classified_items)

# --- Analysis Functions (from analysis.py) ---

def filter_year(consumptions, year: int):
    """
    return only the consumptions from the given calendar year
    """
    return consumptions[consumptions["time"].dt.year == year]

def get_user_consumption_count(user_id: int, consumptions) -> int:
    """
    return number of consumptions by user
    """
    user_consumptions = consumptions[consumptions["user_id"] == user_id]
    return len(user_consumptions)

def get_year_difference(count: int, previous_count: int) -> int | None:
    """
    return the percentage change in total consumptions from the previous year,
    as a whole number (50 means 50% more, -50 means 50% fewer),
    or None if there were none that year to compare with
    """
    if previous_count == 0:
        return None
    return round((count - previous_count) / previous_count * 100)

def get_top_items(consumptions, items, top_n=5, user_id: int=None):
    """
    return top items

    will filter for user_id if provided

    Args:
        user_id: int
    """

    if user_id != None:
        consumptions = consumptions[consumptions["user_id"] == user_id]

    top_items_counts = consumptions["item_id"].value_counts().head(top_n)
    top_items_ids = top_items_counts.index.tolist()

    # Get item names from the original items dataframe
    top_item_details = items[items["item_id"].isin(top_items_ids)]
    
    # Create a mapping from item_id to name
    id_to_name = pd.Series(top_item_details.name.values,index=top_item_details.item_id).to_dict()
    
    names = [id_to_name.get(item_id, "Unknown") for item_id in top_items_ids]
    counts = top_items_counts.tolist()

    return list(zip(names, counts))


def get_user_top_categories(user_id: int, consumptions, items, top_n=5):
    """
    return top categories consumed by user
    """
    user_consumptions = consumptions[consumptions["user_id"] == user_id]
    merged = pd.merge(
            user_consumptions,
            items[["item_id", "category"]],
            on="item_id",
            how="left"
            )
    top_categories_counts = merged["category"].value_counts().head(top_n)
    
    return list(zip(top_categories_counts.index, top_categories_counts.values))

def get_user_variety(user_id: int, consumptions) -> int:
    """
    return number of unique items consumed by user
    """
    user_consumptions = consumptions[consumptions["user_id"] == user_id]
    unique_items = user_consumptions["item_id"].nunique()
    return unique_items

def get_day_distribution(timestamps: list[pd.Timestamp]) -> str:
    """
    return each day of the week and how many consumptions
    """
    counts = {"Monday": 0, "Tuesday": 0, "Wednesday": 0,
            "Thursday": 0, "Friday": 0, "Saturday": 0, "Sunday": 0}

    for ts in timestamps:
        day = ts.day_name()
        counts[day] += 1

    return counts

def get_percentile(value: int, all_values: list[int]) -> int:
    """
    returns the percentile of a value as a whole number, where lower is better

    never below 1, so the top user reads as "top 1%" rather than "top 0%"
    """
    n_total = len(all_values)
    if n_total == 0:
        return 1
    n_le = sum(1 for v in all_values if v <= value)
    percentile_rank = (n_le / n_total) * 100
    return max(1, round(100 - percentile_rank))

def get_weekly_consumptions(consumptions, user_id: int = None, week_freq: str = "W-MON", include_empty_weeks: bool = True, as_dicts: bool = False) -> list:
    """
    Return weekly consumption totals

    Args:
        user_id: user id to filter consumptions by. If None, get for all users.
        consumptions: pandas DataFrame with at least columns ['user_id', 'time']
                      where 'time' is a datetime-like column
        week_freq: pandas offset alias for the day weeks start on. Default "W-MON"
                   (Monday to Sunday). Change to "W-SUN" etc. as needed.
        include_empty_weeks: if True, fills in weeks with zero counts between
                             the first and last week for that user.
        as_dicts: if True, returns a list of dicts:
                  [{"week_start": "YYYY-MM-DD", "consumptions": int}, ...]

    Returns:
        If as_dicts is False: a list of ints (counts) ordered chronologically.
        If as_dicts is True: a list of dicts with 'week_start' (ISO date string) and 'consumptions'.
    """
    # filter for the user
    if user_id is not None:
        user_c = consumptions[consumptions["user_id"] == user_id].copy()
    else:
        user_c = consumptions.copy()
    if user_c.empty:
        return []

    # ensure 'time' is datetime
    user_c["time"] = pd.to_datetime(user_c["time"])

    # group by weekly periods, labelled by the day the week starts
    weekly_counts = user_c.groupby(
        pd.Grouper(key="time", freq=week_freq, label="left", closed="left")
    ).size().sort_index()

    # optionally fill missing weeks between first and last
    if include_empty_weeks and not weekly_counts.empty:
        start = weekly_counts.index.min()
        end = weekly_counts.index.max()
        full_idx = pd.date_range(start=start, end=end, freq=week_freq)
        weekly_counts = weekly_counts.reindex(full_idx, fill_value=0)

    # return either simple list of ints or list of dicts with week start date
    if as_dicts:
        return [
            {"week_start": ts.strftime("%Y-%m-%d"), "consumptions": int(count)}
            for ts, count in weekly_counts.items()
        ]
    return [int(x) for x in weekly_counts.tolist()]

def gen_user_recap(user_id: int, consumptions, previous_consumptions, items):
    """
    generate recap for a user id

    previous_consumptions holds the year before's consumptions, for comparison
    """
    recap = {
        "user_id": user_id,
        "recap": {
            "consumptions": {},
            "days": {},
            "top_items": [],
            "categories": []
        }
    }

    recap["recap"]["consumptions"]["consumption_count"] = get_user_consumption_count(user_id, consumptions)

    if recap["recap"]["consumptions"]["consumption_count"] == 0:
        return None

    previous_count = get_user_consumption_count(user_id, previous_consumptions)
    recap["recap"]["consumptions"]["previous_year_count"] = previous_count
    recap["recap"]["consumptions"]["year_difference"] = get_year_difference(
        recap["recap"]["consumptions"]["consumption_count"], previous_count
    )

    # weekly consumption totals (list of dicts with week_start + consumptions)
    recap["recap"]["weekly_counts"] = get_weekly_consumptions(
        consumptions, user_id=user_id, as_dicts=True
    )

    for item, count in get_top_items(consumptions, items, top_n=5, user_id=user_id):
        recap["recap"]["top_items"].append({"name": item, "consumptions": count})

    for category, count in get_user_top_categories(user_id, consumptions, items, top_n=1000):
        recap["recap"]["categories"].append({"category": category, "consumptions": int(count)})

    recap["recap"]["consumptions"]["variety"] = get_user_variety(user_id, consumptions)

    timestamps = consumptions[consumptions["user_id"] == user_id]["time"].tolist()
    recap["recap"]["days"] = get_day_distribution(timestamps)

    return recap

def gen_global_recap(consumptions, previous_consumptions, items, users, year: int):
    """
    generate global recap for a year

    items count is the number of items added that year

    previous_consumptions holds the year before's consumptions, for comparison
    """
    recap = {
        "consumptions": {
            "count": len(consumptions),
            "previous_year_count": len(previous_consumptions),
            "year_difference": get_year_difference(
                len(consumptions), len(previous_consumptions)
            ),
        },
        "items": {"count": int((items["added"].dt.year == year).sum()), "top_items": []},
        "users": {"count": len(users)},
    }

    for item, count in get_top_items(consumptions, items, top_n=5):
        recap["items"]["top_items"].append({"name": item, "consumptions": count})

    # weekly consumption totals (list of dicts with week_start + consumptions)
    recap["weekly_counts"] = get_weekly_consumptions(
        consumptions, user_id=None, as_dicts=True
    )

    return recap

# --- Main Execution ---

def parse_delay(value):
    """Parses a command line delay in seconds, which can't be negative."""
    delay = float(value)
    if not math.isfinite(delay) or delay < 0:
        raise argparse.ArgumentTypeError("must be 0 or more seconds")
    return delay

def main():
    parser = argparse.ArgumentParser(description='Generate Boozer recaps.')
    parser.add_argument('--import-db', action='store_true', help='Import the generated recaps back into the database.')
    parser.add_argument('--year', type=int, default=pd.Timestamp.now(tz=TIMEZONE).year, help='Year to generate recaps for (default: current year).')
    parser.add_argument('--provider', choices=list(CLASSIFIERS), default='gemini', help='AI provider used to classify new drinks (default: gemini).')
    parser.add_argument('--request-delay', type=parse_delay, metavar='SECONDS', help='Minimum seconds between classification requests (default: '
        + ', '.join(f'{delay:g} for {provider}' for provider, delay in REQUEST_DELAYS.items()) + ').')
    args = parser.parse_args()

    # Step 1: Export data from database
    items, users, consumptions = export_data()
    print(f"Loaded {len(items)} items, {len(users)} users and {len(consumptions)} consumptions")

    previous_consumptions = filter_year(consumptions, args.year - 1)
    consumptions = filter_year(consumptions, args.year)
    if consumptions.empty:
        sys.exit(f"No consumptions found for {args.year}")
    print(f"Using {len(consumptions)} consumptions from {args.year}")

    # Step 2: Classify items with caching
    classified_items_cache = load_classified_items_cache()
    classified_items_df = classify_items(items, classified_items_cache, args.provider, args.request_delay)
    
    # Merge classified categories into items dataframe
    items = pd.merge(items, classified_items_df[['item_id', 'category']], on='item_id', how='left')


    # Step 3: Generate recaps
    print("\nGenerating global recap")
    global_recap = gen_global_recap(consumptions, previous_consumptions, items, users, args.year)
    with open("global.json", "w") as f:
        json.dump(global_recap, f, indent=2)
    print("Exported global recap to global.json")

    print("\nGenerating user recaps")
    recaps = []
    consumption_counts = []
    variety_counts = []

    # First pass
    for user_id in users["user_id"].tolist():
        recap = gen_user_recap(
            user_id,
            consumptions=consumptions,
            previous_consumptions=previous_consumptions,
            items=items
        )
        if recap:
            recaps.append(recap)
            consumption_counts.append(recap["recap"]["consumptions"]["consumption_count"])
            variety_counts.append(recap["recap"]["consumptions"]["variety"])

    # Second pass for percentiles
    for user_recap in recaps:
        user_recap["recap"]["consumptions"]["percentile"] = get_percentile(
            user_recap["recap"]["consumptions"]["consumption_count"],
            consumption_counts
        )
        user_recap["recap"]["consumptions"]["variety_percentile"] = get_percentile(
            user_recap["recap"]["consumptions"]["variety"],
            variety_counts
        )

    print(f"Generated recaps for {len(recaps)} users")
    with open("recaps.json", "w") as f:
        json.dump(recaps, f, indent=2)
    print("Exported recaps to recaps.json")

    # Step 4: Import recaps into database
    if args.import_db:
        print("\nImporting recaps to database...")
        import_recaps_to_db(recaps, args.year)
        import_global_recap_to_db(global_recap, args.year)


if __name__ == "__main__":
    main()
