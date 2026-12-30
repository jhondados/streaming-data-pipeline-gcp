# Streaming Data Pipeline on GCP

A small Apache Beam pipeline that reads events from Pub/Sub, checks the required fields and writes them to BigQuery. Invalid events go to a separate error table.

> **Status:** study project. It does not come from client work, and it has no production results.

## What is in the repository

- `pipeline/beam_pipeline.py`: reading, validation and two outputs, configured for the Dataflow runner.
- The required fields are `event_id`, `user_id`, `timestamp` and `event_type`.

## How it works

```text
Pub/Sub ──▶ parse and validate ──▶ BigQuery table
                    │
                    └── invalid ──▶ BigQuery error table
```

## Known limits

- It was never run in production, and throughput, latency and uptime were not measured.
- It does not remove duplicate events, enrich them or aggregate them by time window.
- No table schema is defined, so both BigQuery tables must already exist.
- Events with missing fields reach the error output as raw bytes. They must become a dictionary before BigQuery accepts them.
- There are no automated tests.

## Next steps

- [ ] Convert every invalid event to one error format.
- [ ] Define the schemas of both tables.
- [ ] Test the validation locally with `TestPipeline`.
- [ ] Remove duplicates by `event_id` and handle late events.
- [ ] Measure throughput and latency, and publish the method with the numbers.

## License

[MIT](LICENSE)

---

Jhon Martinez · [LinkedIn](https://www.linkedin.com/in/jhon-e-martinez/) · [Portfolio](https://jhondados.github.io/portfolio/)
