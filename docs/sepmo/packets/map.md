# map — docs/sepmo/packets/

## Purpose

This directory records format v1 of the archived worker packets.
[The checker](../../../scripts/sepmo_packet.py) validates and compares existing packets.

## Contents

- [packet-format.md](packet-format.md) — packet format v1 and validation commands.
  pins: sepmo-e2/C-001, C-002, C-003
- [packet.schema.json](packet.schema.json) — machine schema for the JSON
  sidecar. `additionalProperties` is false. `packet_version` is `"1"`.
  pins: sepmo-e2/C-001
- [baseline.md](baseline.md) — three converted briefs versus prefix and
  dynamic size, plus E-0 cached/uncached ratios. No token-savings claim.
  pins: sepmo-e2/C-006
- [adoption.md](adoption.md) — link to the original wrapper evaluation.
  pins: sepmo-e2/C-007

## I want to...

| ...do this | go to |
|---|---|
| See the eight field groups and the prefix split | [packet-format.md](packet-format.md) |
| Validate a JSON sidecar | [packet.schema.json](packet.schema.json) |
| Compare packet size to today's briefs | [baseline.md](baseline.md) |
| See which wrapper file would consume a packet | [adoption.md](adoption.md) |
| Check or compare archived packets | [../../../scripts/sepmo_packet.py](../../../scripts/sepmo_packet.py) |

## Pointers

- Up: [../map.md](../map.md)
- Related: [../telemetry/inventory.md](../telemetry/inventory.md)

## Debug

| Symptom | First check |
|---|---|
| A prefix or constraints digest differs | Compare the packet with its archived version. |
| The sidecar and task details disagree | Check that the Markdown and JSON files came from the same run. |
