# THALES migration dashboard

The dashboard previews a MySQL to Google Cloud Spanner migration using sample data. All actions stay in the current tab. Reload the page to reset the preview.

## Run locally

From the repository root, run the following command with Python 3.

```sh
python3 -m http.server 8080 --bind 127.0.0.1 --directory .
```

Open [the dashboard](http://127.0.0.1:8080/). You can also open `index.html` directly. The HTML, CSS, JavaScript, fonts and icons are ready to use without a build step.

## Try the workflow

1. Open **Bulk migration**. Expand an order row to see the partition checkpoints.
2. Click **Pause** and **Resume**, then **Refresh** to advance the sample.
3. In **Load settings**, choose **Skip to completion** and confirm.
4. Start **CDC replication**, run **Data validation**, then try **Cutover & rollback**.
5. Check **Logs & audit** for the simulated transitions. Press `/` to search for a page or table.

The initial snapshot preserves a 2,000-row difference between the overall and per-table counts. The first progress update reconciles the counters.

## Source files

- `index.html` and `style.css` define the fixed shell, scrolling content and responsive layouts.
- `app.js` renders the pages, manages preview state and handles user actions.
- `control.js` implements the control plane, setup forms, schema review and history.
- `schema.js` contains the sample GoogleSQL statements.
- `icons.js` and `motion.js` provide icons, transitions and disclosure interactions.
- `OFL.txt` contains the bundled font license.

This is the standalone version 5 frontend. The connection fields use example values. Connection checks, deployments and traffic changes are simulated. For the separate FastAPI application and its existing dashboard, see the [backend documentation](https://github.com/Lazy-Panda78/Thales_Migration/blob/main/backend/README.md).
