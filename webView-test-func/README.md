## 3. WebView creation, preview, and Takeout flow

### Creation and membership

The management page's `createWeb()` sends a `name` and `source_collection` to the backend. In `create_repoview_entry()`, the backend reads the Collection's members. If an endpoint subset is not supplied, all Collection members are used. `build_index()` records membership, endpoint snapshots, copied endpoint tags, and QP metadata. This index allows the WebView to describe endpoints without copying their full request/response files at creation time.

### Preview

A new WebView gets `front-page.json` initialized to `{}`. The management preview fetches the saved front page and renders its rich-text JSON. The preview code can fall back to mock data if the API is unavailable, so preview appearance alone does not prove that the live API data was used. For evidence, inspect the preview's API response and note whether mock fallback occurred.

### Takeout background job

The `POST /webview/:name/takeout` route builds a manifest and starts the `view_takeout` child operation. It returns an accepted response with a job ID before the copy is complete. The child later sends a callback to `/internal/callback`; `GET /jobs/:id` provides the current status/result if the in-memory job record still exists. Job records reset when the backend restarts.

The job status was **not confirmed here** for `job-1793873106900-4`. If the backend is still running in the user's environment, a read-only check is:

```powershell
$jobId = "job-1793873106900-4"
Invoke-RestMethod "http://localhost:3000/jobs/$jobId" |
    ConvertTo-Json -Depth 10
```

A missing-job response does not prove export failure; the in-memory record may have been lost on restart. Check the output folder and manifest separately.
## 4. Local setup and hosting

The following commands were reported as used. The repository README independently documents the build workflow; exact local success is user-reported rather than captured in a build log.

```powershell
Set-Location "C:\Users\prana\Documents\EDMS InternShip\edms\frontend\webview-template"
npm.cmd ci
npm.cmd run build
python -m http.server 8000 --bind 127.0.0.1
```

Keep the server terminal open, then visit `http://127.0.0.1:8000/webview.html`. The template's `tsconfig.json` compiles TypeScript from `TypeScripts/` into `new-Scripts/`; `webview.html` loads `new-Scripts/webview.js`.

A Takeout folder was separately reported as hosted on port 8001. An HTTP 200 for `repoview-manifest.json` confirms the file was reachable through that server, not that the template consumed or rendered its contents.

**Screenshot placeholder —** Insert the standalone page with DevTools open and Network filtered to Fetch/XHR. The previously shared screenshot showed the template sample and a JavaScript-filtered Network view, so it did not prove Takeout rendering.## 7. Test cases and results

| Test | Expected result | Observed result | Outcome |
|---|---|---|---|
| Load standalone Cards page | Template opens in browser. | Shared screenshot shows it open. | Pass for local template load (reported/screenshot-supported). |
| Check dataset totals | Dataset counts match the page's data. | 100 endpoints, 12 tags, 27 segments. | Pass for bundled sample only. |
| Cards/List and basic interactions | Views, details, QP1/QP2, search, and filters work. | Reported tested; no full test transcript available. | User-reported pass for sample data. |
| Create WebView from a Collection | View indexes the chosen Collection members. | Creation was reported; backend code supports the flow. | Partially verified; retain API response/screenshot if available. |
| Preview WebView | Saved front page is rendered. | Preview observed; mock fallback is possible. | Partially verified; live-data provenance needs confirmation. |
| Start Takeout | Job is accepted and starts asynchronously. | Acceptance message and job ID reported. | Accepted; not equivalent to completion. |
| Inspect Takeout | Manifest and expected endpoint records are present. | Prior shared manifest lists 11 EIDs. | Partially verified from supplied output; recheck local file for final report. |
| Serve Takeout folder | Manifest can be fetched over HTTP. | HTTP 200 reported for manifest. | Pass for file hosting only. |
| Render Takeout in template | The same 11 EIDs appear in the UI. | Page showed 100 sample endpoints; no direct mapping found. | Not verified; integration gap. |
| Open Single-EQP | Endpoint and QP details load. | 404/JSON parse error reported; source path mismatch found. | Fail reported; root cause supported by source. |

**Screenshot placeholders:**

1. Standalone Cards/List page showing sample totals.
2. WebView creation form showing source Collection.
3. Preview showing WebView name/tags and any front-page content.
4. Takeout folder with manifest and `globalEQPData/`.
5. Manifest endpoint list with the 11 EIDs.
6. Single-EQP Network entry showing request URL and 404.
7. Console showing the JSON parse error, if still available.
8. Fetch/XHR Network view showing which data paths the template requests.
