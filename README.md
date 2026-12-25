# Boozer data analysis

## Exporting data
1. Install the requirements from `requirements.txt`.
2. Set environment variable `DATABASE_URL='postgres://username:password@localhost:5432/database_name'`.
    - if running the database from the docker container, the details can be found in `docker-compose.yml`.
3. Optionally set up an AI provider to categorise new drinks. Without one, drinks missing from `items_classified.json` are marked `uncategorised`.
    - Gemini (default): set `GEMINI_API_KEY`. `GEMINI_MODEL` overrides the default model.
    - Claude: run with `--provider claude`, after `ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart`. `CLAUDE_MODEL` overrides the default model.
    - `--request-delay SECONDS` sets the minimum time between requests. The default is 4 for Gemini, to stay within free tier limits, and 0 for Claude. On a paid Gemini tier you can lower it.
4. Run `python recap.py`. It covers the current year; use `--year 2025` for another one.

You'll have two files: `global.json` and `recaps.json`. Add `--import-db` to also save them to the database (`users.recap_<year>` and `global_recaps`).
