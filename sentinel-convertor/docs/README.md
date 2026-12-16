# sentinel-converter documentation

The editable design and plan documents for this repository are:

- [Low-level design](./LLD_sentinel-converter.md)
- [Implementation plan](./IMPLEMENTATION_PLAN_sentinel-converter.md)

This folder will hold `runbook.md` (written in Phase 8).

## Planned Java hierarchy

```text
src/main/java/com/meridian/sentinel/converter/
├── ConverterApplication.java
├── cli/
│   └── ConverterCommand.java
├── config/
│   └── ConverterProperties.java
├── legacy/
│   ├── LegacyFileLocator.java
│   ├── LedgerOneParser.java
│   ├── TradeFixParser.java
│   ├── WatchTowerParser.java
│   └── LimitGuardParser.java
├── model/
│   ├── LegacyEvent.java
│   └── DayState.java
├── mapping/
│   ├── LedgerOneMapper.java
│   ├── TradeFixMapper.java
│   ├── WatchTowerMapper.java
│   ├── LimitGuardMapper.java
│   ├── StatusRules.java
│   └── Timestamps.java
├── action/
│   └── ActionDerivationService.java
├── envelope/
│   ├── EnvelopeFactory.java
│   ├── MessageIdFactory.java
│   └── JsonlWriter.java
├── validation/
│   └── ContractValidationGate.java
├── publish/
│   ├── PhasedPublisher.java
│   ├── BarrierWaiter.java
│   └── TopicProvisioner.java
└── dualrun/
    ├── StateReader.java
    ├── DualRunComparator.java
    └── ManifestDiff.java
```

These files are planned, not yet implemented. Contract models, builders,
serializers, parsers, validators, and Kafka conventions come from the
`sentinel-contract` dependency and are not recreated in this project. Focused
tests will accompany the implementation.

## Implementation phases

The hierarchy is organized by package, not by phase. The planned phases are:

| Phase | Scope |
|---|---|
| 0 | Bootstrap, Maven configuration, mock data, `ConverterApplication` and smoke test |
| 1 | Configuration, core model, LedgerOne and WatchTower |
| 2 | TradeFix and LimitGuard |
| 3 | Action derivation |
| 4 | Contract-backed envelope creation, validation and JSONL output |
| 5 | Publishing, barriers, CLI and scripts |
| 6 | Dual-run comparison and reconciliation |
| 7 | Offline golden tests, coverage and integration tests |
| 8 | Runbook and hand-over |

Some files are extended in later phases. The hierarchy lists planned application
classes; tests, configuration, scripts, mock data and documentation are also
needed. See the implementation plan for tasks and verification gates.
