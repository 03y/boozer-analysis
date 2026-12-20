# Boozer data analysis

## Exporting data
1. Install the requirements from `requirements.txt`.
2. Set environment variable `DATABASE_URL='postgres://username:password@localhost:5432/database_name'`.
    - if running the database from the docker container, the details can be found in `docker-compose.yml`.
3. Optionally set `GEMINI_API_KEY` to categorise new drinks. Without it, drinks missing from `items_classified.json` are marked `uncategorised`.
    - `GEMINI_MODEL` overrides the default model.
4. Run `python recap.py`. It covers the current year; use `--year 2025` for another one.

You'll have two files: `global.json` and `recaps.json`. Add `--import-db` to also save them to the database (`users.recap_<year>` and `global_recaps`).
