# Import and Refresh Failure Remediation Plan

## Scope

Repair the three user-facing worker failures recorded on 2026-12-01 without
weakening source validation or update ownership guarantees.

## Evidence

- Sleeper league `726159159862628352` has zero-score provider rows in weeks
  1 through 6 and scored rows in weeks 7 through 18. The quick importer stops
  after three zero-score weeks and incorrectly calls it unplayed.
- A tokened Yahoo refresh already owns a durable UI dispatch claim, but its
  worker repeats an entitlement read before recording `running`. That read
  timed out before any provider work.
- ESPN league `gooners_2026` has eleven teams and one legitimate bye per
  regular-season week. The canonical schedule resolver accepts `TBD` as an
  unassigned opponent but rejects `BYE`, yielding exactly fifteen unresolved
  opponents.

## Changes

1. Preserve zero-score Sleeper weeks as non-played rows but continue scanning
   the configured season window, for both matchup and roster fetchers. Keep
   the existing stop rule for genuinely absent provider weeks.
2. When a worker has a dispatch token, claim `running` first and rely on its
   guarded transition as authorization. Keep the entitlement read for direct
   executions without a token.
3. Treat canonical `BYE` schedule rows like `TBD` rows for missing-opponent
   validation while continuing to fail closed for every actual matchup whose
   opponent identity cannot be established.
4. Classify Yahoo's upstream connection-reset response as a bounded,
   retryable service failure without admitting OAuth or request errors.

## Regression Coverage

- A normal Sleeper historical import reaches a later scored week after several
  zero-score weeks, for both matchup and roster data.
- A tokened execution succeeds when the reader would time out and still emits
  the guarded `running` claim. A direct execution still reads entitlement.
- A full ESPN schedule with a verified bye resolves its team identity without
  inventing an opponent, while a non-bye missing opponent remains rejected.
- The exact Yahoo upstream connection-reset response uses the existing three
  attempt retry boundary.

## Verification

Run the focused unit suites, then the full relevant worker tests. Push the
worker change, confirm GitHub Actions uses the new commit, rerun the two
failed refreshes through the normal dispatch path, and verify their Fly
receipts and active-season rows. Re-run the failed Sleeper import and verify a
single committed publication with matchup and roster rows.
