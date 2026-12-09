# UNSEEN watcher

Read-only watcher for wallets suspected to belong to the UNSEEN team on Elysium.
It never sends transactions. GitHub Actions runs it every 15 minutes, and it
pushes alerts to the ntfy app on your phone.

- `unseen_watchlist.json` lists the wallets watched and why. Edit it to add or remove
  wallets. Wallets that receive UNSEEN from a watched wallet are added automatically.
- `unseen_watch_state.json` holds the last block checked, so runs never skip blocks.
- `unseen_watch_alerts.csv` logs every outflow seen.
- The `NTFY_TOPIC` repository secret is the topic your phone subscribes to in the ntfy app.

To check now, open the Actions tab, pick UNSEEN watcher, and click Run workflow.
To pause, open the Actions tab, pick UNSEEN watcher, and choose Disable workflow.
