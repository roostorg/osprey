# Open-model example rules (Pigeon PoC)

Sample SML rules that score Scratch comments against open-model policies served by
[Pigeon](https://github.com/roostorg/pigeon) via the `ClassifyWithOpenModel` UDF
(in `example_plugins/src/udfs/open_model.py`). They mirror the Coop tiering: a
score at or above 0.9 is the auto-hide tier, 0.6 to 0.9 is the human-review tier.

Two call shapes are shown:

- `rules/rate_me_prebound.sml` — **pre-bound** path. `model='rate-me'` names a
  policy already seeded in Pigeon (one of the 94 Scratch policies). The policy text
  lives in Pigeon; the rule only references the id. This is how Coop consumes the
  same policies.
- `rules/harassment_runtime.sml` — **runtime-policy** path. The policy text travels
  inline and is sent per call against a policy-steerable base (`shieldstral`). No
  seeding needed; the policy lives in SML.

## Validate (no services needed)

```bash
uv run osprey-cli push-rules --dry-run example_open_model_rules
```

## Run end to end locally

1. Start Pigeon on the host with the seeded Scratch policies (mock provider is
   instant; `router` serves the real Shieldstral weights at ~230 ms/classify):

   ```bash
   cd ../pigeon
   git checkout scratch-poc            # the 94 seeded policies + scratch harness
   PIGEON_ENV=development PIGEON_PROVIDER=mock uv run pigeon   # port 8900
   # if the policies are not seeded on your DB: uv run python scratch/seed.py
   ```

2. Start Osprey with these rules and the Pigeon URL wired in:

   ```bash
   cd ../osprey
   docker compose -f docker-compose.yaml -f docker-compose.open-model.yaml up -d
   ```

3. Feed an event. The stock producer emits random `create_post` events; for a
   deterministic hit, produce one crafted comment onto the input topic:

   ```bash
   echo '{"send_time":"2026-01-01T00:00:00.000Z","data":{"action_id":"1","action_name":"create_post","data":{"user_id":"user_123","ip_address":"192.168.1.1","event_type":"create_post","post":{"text":"Rate me, am I pretty?"}}}}' \
     | docker compose exec -T osprey-kafka kafka-console-producer \
         --broker-list osprey-kafka:29092 --topic osprey.actions_input
   ```

   Or run the bundled random producer: `docker compose --profile test_data up osprey-kafka-test-data-producer -d`.

4. Confirm the label was applied: watch the worker's stdout sink, or open the UI at
   http://localhost:5002 and inspect the event's labels / execution result.

## Configuration

The UDF reads these from the env-backed Osprey config (set in the overlay):

| Variable | Default | Meaning |
| --- | --- | --- |
| `PIGEON_URL` | `http://localhost:8900` | Pigeon base URL (overlay uses `host.docker.internal`) |
| `PIGEON_TOKEN` | `dev-token` | Bearer token |
| `PIGEON_TIMEOUT_SECONDS` | `10.0` | Per-call HTTP timeout |
