# What `pr.yml` gates, and how that scope was measured

`pr.yml` builds every module and runs the unit tests that pass **without a MaxCompute
project**, on JDK 8 and JDK 21. Keeping the gate credential-free is what lets a pull
request from a fork be checked at all.

All counts below were measured locally at commit `34e7054c` (0.62.1-public), Maven 3.8.7,
JDK 8.0.502 and JDK 21.0.12, with no service credentials in the environment.

| Step | JDK 8 | JDK 21 |
| --- | --- | --- |
| `clean install -DskipTests` (21 reactor modules) | pass, 101 s | pass, 65 s |
| Full suites of the credential-free modules | pass, 169 s — 101 classes, 561 tests, 0 failures, 0 errors, 9 skipped | pass, 152 s — 100 classes, 560 tests, 0 F, 0 E, 4 skipped |
| Curated list as shipped (51 classes) | pass, 49 s — 297 tests, 0 F, 0 E, 1 skipped | pass (same list, see below) |
| Curated list, second run | pass, 48 s — identical class set | — |
| Curated list of 52 before the two exclusions | pass, 63 s — 52 classes, 302 tests, 0 F, 0 E, 1 skipped | pass, 55 s — 52 classes, 302 tests, 0 F, 0 E, 0 skipped |
| Same curated list, rerun | pass, 51 s — identical class set | — |
| A deliberately failing assertion added to the curated list | **fails the step**, 4 s | — |

The one class reported on JDK 8 but not on JDK 21 is
`com.aliyun.odps.examples.graph.ClassLoaderTest`: it is `@Ignore`d at class level, and
surefire only writes a report for it under JDK 8. Not a gap in the gate.

## Coverage

`src/test/java` holds 345 `.java` files, 242 of which follow the surefire naming
convention (`*Test` / `*Tests` / `*IT`) and declare 1,320 `@Test` methods. This gate runs
152 of those 242 classes (63%), covering 853 of the 1,320 declarations (65%). The other 90
classes fall into the groups below.

Two classes pass offline but are **deliberately not in the gate**, because a gate that goes red
on its own is a gate people learn to ignore:

- `UpsertStreamImplReproTest.flushRetriesWhenServerStopsReadingRequestBody` fails an assertion
  (`write attempts: 1`) that has nothing to do with credentials. Not flaky — run on its own it
  failed identically twice under JDK 8 and once under JDK 21 (~7.5 s each, same line). It arrived
  with `4fed5ef7`, and its class name says it is a repro fixture, but nothing records which
  behaviour it expects. Settling that is product behaviour and belongs in its own change.
- `UpsertProxyAuthTest.withoutCredentialTheConnectIsRefusedAsBefore` drives a local
  authenticating proxy and waits on a counter bounded at 10 s while the assertion allows 20 s.
  Green in all five serialized local runs that executed it (3.73-3.81 s each; five further reports from a period where several Maven jobs shared the worktree are excluded as untrustworthy) and in six of the
  seven runner lanes that reached it (0.626-0.991 s). The seventh timed out at 20.585 s with
  `TimeoutException ... authNone=1 authOk=0 authBad=0` — on the very run whose other lane passed
  it in 0.746 s. Same commit, same code, two lanes, one result: runner load meeting a bounded
  poll, not behaviour. It needs a deterministic wait rather than a larger timeout, and until then
  it does not belong in a gate people have to re-run.

Neither is retried, `continue-on-error`-ed or skipped; they are simply not listed, and both are
named here so the gap is visible rather than silent.

1. **62 `odps-sdk-core` classes fail offline.** With no credentials they stop at
   `IllegalArgumentException: AccessId should not be empty.` — 43 stop only there, 17 also
   hit a second error while tearing down, and `com.aliyun.odps.utils.CSVRecordParserTest`
   fails in a static initializer (`CSVRecordParserTest.java:44`) that builds a client. One
   more, `com.aliyun.odps.tunnel.impl.UpsertStreamImplReproTest`, fails an assertion instead —
   see the exclusions above, so 61 of the 62 are credential-dependent.
2. **5 `odps-sdk-core` classes plus 4 others execute nothing offline.** `ProxyEgressE2ETest`
   is opt-in behind `-Dodps.e2e=true`; `MaxQATest`, `MergeTaskTest`, `TenantTest`,
   `AklessAccountTest` skip every method without a project; and `TenantSecurityManagerTest`
   (the one under `com.aliyun.odps`, not `com.aliyun.odps.security`),
   `com.aliyun.odps.udf.local.sandbox.JniTest` and
   `com.aliyun.odps.table.read.split.BucketSplitOrderTest` declare no `@Test` at all.
3. **The two local-mode impl modules stay out.** `odps-sdk-impl/odps-common-local` and
   `odps-sdk-impl/odps-mapred-local` run 41 tests offline and 5 of them error, because they
   expect a prepared local warehouse directory on disk. A follow-up can add them back once
   that fixture is created inside the job.

Separately: 103 of the 345 files under `src/test/java` do not match the surefire naming
convention, so no `mvn test` — here or in CI — ever runs them. Most look like helpers
(`MRUnitTest` subclasses, example mappers and reducers), but if any of them was meant to be
a test, its file name needs to change.

## Two date/time tests depend on the host time zone

Found by running this gate on a GitHub runner (which defaults to UTC) after it had passed
locally. Both fail there and pass here, and the reason is the host clock, not credentials:

- `com.aliyun.odps.data.ArrayRecordTest.testDateZonedDatetimeTransfer`
  (`odps-sdk-commons`, `:586` → `:599`) builds its expected value from a `SHANGHAI_CALENDER`
  formatter while the method under test calls `ZoneId.systemDefault()` (`:624`). The
  `GMT_CALENDER` case on the line above it is commented out, so the assertion only holds when
  the JVM zone already is Asia/Shanghai.
- `com.aliyun.odps.data.converter.OdpsRecordConverterTest.testCustomOneComplexData`
  (`odps-sdk-core`, `:929`) compares a struct field rendered as
  `2023-11-11T01:01:01.123456789+08:00[Asia/Shanghai]` against whatever the host zone yields.

Measured with the same command under three zones, JDK 8:

| `TZ` | result |
| --- | --- |
| `Asia/Shanghai` | pass, `Tests run: 18, Failures: 0` |
| `UTC` | fail, `expected:<1927-12-31T15:54:07Z[UTC]> but was:<1927-12-31T23:54:07+08:00[Asia/Shanghai]>` |
| `America/Los_Angeles` | fail, same shape with `-08:00[America/Los_Angeles]` |

`pr.yml` therefore pins `TZ: Asia/Shanghai` for the job, which matches what these tests
already assume and hides no failure. The coupling itself belongs in the tests: whether
`DATE`/`DATETIME` conversion should follow the JVM zone or a fixed one is a behaviour
decision, and changing it is out of scope for a CI change.

## Adding a class to the curated core list

A class belongs there only if it passes with no credentials configured:

```bash
mvn -B -ntp -pl odps-sdk/odps-sdk-core -Dsurefire.failIfNoSpecifiedTests=false \
    -Dtest=YourTest test
```

If it passes, add it to `CORE_TESTS` below; if it needs a project, leave it out and record
it here. Please do not pair a new class with `continue-on-error`, `-DskipTests`, or
`|| true` — a step that cannot fail is not a gate.

## Gaps this change does not close

- `main.yml`, the tag-triggered release build, passes `-DskipTests`, so artifacts reach
  Maven Central without any test having run in that job. Changing that is a release
  decision, and a PR-time workflow cannot settle it.
- `codeql.yml` here is widened to the active release lines. That alone will not turn its
  scheduled runs green: the recent ones fail at "Perform CodeQL Analysis" with
  *"CodeQL analyses from advanced configurations cannot be processed when the default setup
  is enabled"*. Someone with admin rights needs to pick one of the two CodeQL setups.
- The 62 credential-dependent `odps-sdk-core` classes still have no automated runner in this
  repository. They need a live project, so a scheduled job with credentials is the natural
  home for them; that is outside this change.
