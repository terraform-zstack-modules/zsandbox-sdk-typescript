import assert from "node:assert/strict";
import { test } from "node:test";
import { SandboxError } from "../dist/index.js";

test("uncertain writes never recommend replay", () => {
  for (const [status, code, recovery] of [
    [404, "NOT_FOUND", "stop"],
    [404, "PREVIEW_NOT_CREATED", "not_created"],
    [409, "PREVIEW_UNCONFIRMED", "check_original"],
    [403, "FORBIDDEN", "stop"],
    [429, "LIMIT", "retry_read"],
    [503, "OUTCOME_UNKNOWN", "retry_read"],
    [undefined, "LOCAL_ABORT", "retry_read"],
  ]) {
    const error = new SandboxError(code, status);
    assert.equal(error.recovery(false), recovery);
    assert.equal(error.recovery(true), recovery === "retry_read" ? "check_original" : recovery);
  }
});
