# eventcontract

Go implementation of the Observa CloudEvents v1 profile. It is the single
validation implementation used by the ingestion service and the processing
consumer, so both apply identical rules.

Module: `github.com/observa-platform/observa/libs/eventcontract`. It has no
dependencies outside the Go standard library and no knowledge of transport,
storage or tenants.

## Usage

```go
event, err := eventcontract.Decode(body) // body: one JSON document
if err != nil {
    // reject: the event does not conform to the contract
}
fmt.Println(event.ID, event.Data.EventName)
```

| API | Purpose |
|---|---|
| `Decode([]byte) (Event, error)` | Parse one JSON value strictly, then `Validate` |
| `(Event) Validate() error` | Check every profile rule on an already-decoded event |
| `Event`, `EventData`, `EventContext`, `EventError` | Typed representation of the contract |
| `CloudEventsSpecVersion`, `JSONContentType`, `EventDataSchema` | Required envelope values |
| `MaxEventIDLength`, `MaxSourceLength`, `MaxEventNameLength`, `MaxAttributes` | Size limits |

`Decode` rejects:

- unknown fields;
- trailing JSON values;
- explicit `null` for optional fields.

Field-level rules are listed in
[data contracts](../../docs/data-contracts.md#1-event-http-request-body).

Byte limits and UTF-8 enforcement are the caller's responsibility. The ingestion
service limits body size. The processing consumer rejects invalid UTF-8, which
`encoding/json` would otherwise silently replace with U+FFFD.

## Keeping the contract consistent

The same contract is published as JSON Schemas in [`schemas/`](../../schemas).
When a rule changes:

1. Update `event.go` and its tests.
2. Update the matching schema file.
3. Update the cases in [`tests/fixtures/event-contract-cases.json`](../../tests/fixtures/event-contract-cases.json).
4. Run both checks:

```sh
go test ./...                                   # in this directory
python scripts/validate_event_schemas.py        # from the repository root
```

The schema validator needs `pip install -r requirements-dev.txt`.
