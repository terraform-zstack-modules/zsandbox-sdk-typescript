# ZSandbox TypeScript SDK

The SDK targets Node.js 22 or later. It uses a tenant OIDC or application token supplied by the calling process and binds requests to the configured origin. The package exports a Node.js entry point and its TypeScript declarations, with the Node.js types the declarations use.

Run `npm ci` followed by `npm test` and `npm pack`. The wire table is generated from the ZSandbox service export with the 19 Sandbox Python 0.4.0 compatibility operations. The current candidate needs a service with the corresponding runtime capabilities before the analytics example can run.

Instantiate `SandboxClient` with an HTTPS tenant origin and a token getter. Use a known request key for each write. If a request returns `UnknownOutcome`, inspect the known execution ID or repeat the original request and arguments with the same key. Set an `AbortSignal` deadline on waits and file operations.

Pass the last fully processed event cursor to `events` after a disconnect. An aborted local wait returns `LOCAL_ABORT`. Invoke `cancelExecution` with an explicit request key to request remote cancellation. The artifact download writes to private staging, verifies the published SHA-256 and links the result to a new destination.

The [server-side report example](examples/report.mjs) takes a CSV, a JSON document with the `setup`, `failed` and `report` Python cells and the `artifacts` list, and a private output directory. Each artifact entry has a workspace `path` and `contentType`. Run it in a project with the package installed. Set `ZSANDBOX_ENDPOINT`, `ZSANDBOX_TEMPLATE`, `ZSANDBOX_TOKEN`, `ZSANDBOX_REPORT_READER_ID` and `ZSANDBOX_REPORT_READER_TOKEN` in the Node.js process. The script resumes the upload, publishes the reports and downloads them as the granted reader after the Sandbox is reclaimed.

## Workspace operations

Call `submitWorkspace(intent, key, signal)` with a WorkspaceIntent. After a local abort or Pending, call `workspaceOperation(key, freshSignal)` using the same key. Applied confirms the operation. Conflict and Expired require a fresh workspace read. Use `workspace(id)` to inspect the lease, current sandboxId and available versions. Renewal is always explicit.

## Inventory and diagnostics

Check the `inventoryQuery` feature before sending extended inventory filters. Use `client.inventory({ sandboxId })` for an exact match and `client.inventory({ sort: "expiresAt", order: "asc" })` to order by expiry. The default is newest creation first. Keep the same order and filters on subsequent cursor pages. Per-row action hints and the page creation hint reflect a past observation. Missing or unknown hints never grant permissions.

Check `diagnosticTail` before requesting the extended diagnostic filters. Use the optional `generation`, `executionId` and `after` fields on logs, executions or lifecycle. Keep a fixed half-open UTC interval to reproduce a historical failure. Omit the end when following new entries. For older pages use nextCursor as cursor. To read newer entries, send the first page's watermark as after without a cursor and keep all filters unchanged. Continue with the returned watermark while hasMore is true. Sequence is a decimal string scoped to a sandbox and feed. Treat expired or truncated results as incomplete.

Use `await client.capabilities(signal)` to discover optional features. Original `create` and `list` requests retain their paths. For labels, pass a stable key and use only nonsecret metadata. If a reply is lost, retain the exact operation and inputs.

```ts
const { sandboxId } = await client.createLabeled("agent-linux-v3", { team: "qa" }, "qa-01", {}, signal);
const page = await client.inventory({ labelKey: "team", labelValue: "qa", limit: 12 }, signal);
const samples = await client.metrics(sandboxId, { step: 60 }, signal);
const latest = await client.latestMetrics([sandboxId], signal);
```

Each page request is explicit. Reuse all filters with `cursor: page.nextCursor` and omit offset. Times use RFC3339 and the end is exclusive. Pass the same AbortSignal to subsequent pages. Read `executions`, `lifecycle`, `logs` and `network` to inspect an instance. `concurrency(signal)` reports current project data. Check sample quality and page completeness. Values can be absent or null, and measured zero is distinct. An unfamiliar state does not confirm success. Denial and unavailable routes raise errors.

## Discovery

The 0.1.0-rc.12 candidate adds ten read operations. Request a single page with `await client.directory(id, { path: "src", limit: 20 }, signal)`. Retain filters with each `nextCursor`. Restart at the first page on a directory conflict. If `truncated` is true the scan may omit files.

Use `artifacts`, `artifactRecipients` and `artifactInbox` to inspect publications and grants. Metadata permission cannot authorize a download. Use `workspaces({ sandboxId: id })` for bindings. Only create accepts `displayName`. A page read never renews a lease.

Check `available` in `templates` or `template` before selection. Admission can still fail. Use `templateBuilds`, `templateBuildLogs` and `templateTags` to read authorized evidence. A removed tag has an empty version and a previous target. Template administration is outside the tenant client.

### Explicit workspace renewal and disk wake

```ts
const w = await client.workspace(workspaceId);
if (confirmRenew && w.renewable === true && w.serverTime && w.sandboxId && w.deadlineVersion != null) {
  const op = await client.submitWorkspace({ action: "renew", workspaceId, sandboxId: w.sandboxId,
    lease: w.lease, deadlineVersion: w.deadlineVersion, ttlSeconds: 300 }, renewalKey);
}
```

Use UTC `serverTime` to interpret `instanceExpiresAt`, `leaseExpiresAt` and
`renewalLimitAt`. Missing fields are unknown. Consult `renewalReason` for refusals.
Never use `lastSandboxId` or `lastLease` for writes. After a rejected memory
wake, re-read the workspace and verify the selected version and its
`sourceSandboxId`. Only after confirming process loss call
`await client.submitWorkspace({ action: "wake", mode: "disk", workspaceId, versionId: chosen, lease: w.lease, ttlSeconds: 300 }, diskKey)`.
Use a new key for this distinct action. Never retry on permission denial.

## Inventory suggestions

Check `inventoryAssist` first. Combine up to five distinct exact keys with AND. Keep their order when continuing a cursor. Request prefix suggestions separately. The response contains at most ten visible hints. Never put secrets in metadata. On older services use one legacy label filter.

```
const page = await client.inventory({labels: [["team", "qa"], ["stage", "demo"]]});
const hints = await client.inventory({suggest:"team="});
```

## Read-only preview lookup

Use the same sandbox, execution, request key and original lifetime in seconds (120 here). This sends one lookup without reopening the preview on port 8080.

```
const receipt = await client.lookupPreview(sandboxId, executionId, 120, originalKey, signal)
```

A closed receipt retains its preview ID. Only HTTP 404 with `PREVIEW_NOT_CREATED` confirms absence. Keep the key for `PREVIEW_UNCONFIRMED` (409), other 404 responses, denied access, cancellation and transport failures. Check access before looking up again. Never fall back to opening automatically.

## License

[Apache License 2.0](LICENSE)

To compare a directory version, use `await client.directory(id, { checkVersion: digest, generation: 7 })` with the same path and generation as the original page. Omit paging. A result of `unknown` or an unsupported check requires manual refresh. Directory equality does not authorize writes.

For logs, lifecycle or execution history, reuse the server time and a visible sequence from the same feed and filters, e.g. `await client.logs(id, { asOf: page.asOf, anchor: row.sequence, direction: "older" })`. Keep sequence as a decimal string. The first page includes the anchor. Keep all parameters on cursor pages, choose older or newer and omit after. Refresh from the first page if the server time expires after ten minutes.
