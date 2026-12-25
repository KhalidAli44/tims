# TIMS - Torn Item Market Stocks
Live Torn item-market tracker. `collector.py` polls the item market every 15 minutes (GitHub Actions), stores
history as CSV on the `gh-pages` branch, and `web/index.html` renders it as forex-style delta bars.
Setup: add the `TORN_API_KEY` repository secret, run the `collect` workflow, enable Pages from `gh-pages` / root.
