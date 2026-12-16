# sentinel-contract runbook

## Prerequisites

Use Windows PowerShell, JDK 17+ on `PATH`, and Maven. The scripts find `mvn.cmd` on `PATH`, then IntelliJ's bundled Maven, then `SENTINEL_MVN` (the full path to `mvn.cmd`). No Kafka, database, Docker or external pack is required to build. Commands below run from the component root. If PowerShell blocks scripts, obtain approval for the process-only `Bypass` shown; it does not change persistent policy.

## Check, build, test and install

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\doctor.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o test
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o install
```

`verify` runs tests and enforces 80% line coverage. Without `sentinel.pack.dir`, the external drift test is explicitly skipped. To compare all bundled fixtures and the schema with a pack, add `'-Dsentinel.pack.dir=C:\path\to\sentinel-pack'` before `verify`. Reports are in `target\surefire-reports` and `target\site\jacoco`. The performance defaults are 50,000 records and 30 seconds; Maven properties `perf.records` and `perf.max-seconds` override them. If offline resolution reports a missing artifact, retry the same command without `-o`, then retry offline.

Consumers use Maven coordinates `com.meridian.sentinel:sentinel-contract:1.0.0` after `install`.

## Parse and validate

In a Java method, import `com.meridian.sentinel.contract.*` and supply `byte[] input`:

```java
var options = ContractOptions.builder().build();
var outcome = new EnvelopeParser(options).parse(input);
if (outcome instanceof ParseOutcome.Rejected r)
    throw new IllegalArgumentException(r.reasonCode() + ": " + r.detail());
var parsed = (ParseOutcome.Parsed) outcome;
var validator = new RecordSchemaValidator(options);
for (var record : parsed.records()) {
    var errors = validator.validate(parsed.header().get("modelCode").textValue(), record);
    if (!errors.isEmpty()) throw new IllegalArgumentException(errors.get(0).reason());
}
```

This covers checks 1, 2, 3 and 5 only; callers own the other checks. Validation does not inspect `extra`. Defaults are in `src\main\resources\contract\sentinel-contract.properties`; overrides are described in the implementation plan.

## Reset and troubleshooting

To reset build output, after approval remove only this component's `target` directory: `Remove-Item -LiteralPath .\target -Recurse -Force`. Do not delete the fixture pack or prune the Maven cache. Re-run `verify` to rebuild.

If Java or Maven is missing, fix `PATH` or set `SENTINEL_MVN` and rerun `doctor.ps1`; inspect its non-zero exit and error message. If a Maven artifact is missing offline, use the online retry above. If the 30-second performance test fails, inspect the measured time and CPU load rather than silently raising the limit. Plan linting requires a working Python 3 interpreter and `check_plan.py`; on this machine `python` may be a Microsoft Store stub and `py` may be absent. Use an approved temporary runtime or an existing Python installation; this is not required for the Maven build.
