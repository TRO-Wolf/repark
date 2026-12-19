# SEPMO compact worker packet format v1

This is the archived format used in the September 2026 pilot. Each packet has a Markdown
document and a [JSON sidecar](packet.schema.json). The Markdown starts with a fixed prefix
and separates the task details with a `## Dynamic` heading.

## Stable prefix

The checker compares the prefix and ordered list of constraints against their archived digests.
It also scans the dynamic section for phrases such as “trailers are allowed” and “you may push”.
That scan does not prove that the sections agree.

## Eight field groups

Field groups follow the efficiency brief §6. Types below match
[`packet.schema.json`](packet.schema.json).

### 1. Identity

| Field | Type | Description |
|---|---|---|
| `unit` | string | Unit id (lane or ledger key) |
| `role` | `actor` \| `critic` | Packet role |
| `attempt` | integer ≥ 1 | Attempt number |
| `packet_format_version` | `"1"` | Same as `packet_version` |
| `task_reference` | string | Brief title or task name |
| `adapter` | `muse` \| `grok` \| `glm` \| `opus` | Worker adapter |

### 2. Source identity

| Field | Type | Meaning |
|---|---|---|
| `repository` | string | Product repository name (`repark`) |
| `base_revision` | string | Base git sha (7–40 hex) |
| `working_diff_identity` | string | Working-tree identity at assembly; empty when unknown |
| `untracked_inputs` | string[] | Untracked inputs the unit may read |
| `brief_hash` | string | SHA-256 of the sanitized brief bytes used at assembly |

### 3. Authority

| Field | Type | Description |
|---|---|---|
| `contract` | string | Engineering contract (`AGENTS.md`) |
| `binding_version` | string | Bound SEPMO spine version |
| `source_references` | string[] | Paths the worker may open for the full rule |
| `constraints` | string[] | Verbatim stable-prefix rules. The digest covers both their order and text. |

Markdown does not restate the constraint sentences. It points at the prefix.

### 4. Scope

| Field | Type | Description |
|---|---|---|
| `objective` | string | What the unit must produce |
| `requirement_ids` | string[] | Unit / clause identifiers |
| `acceptance_criteria` | string | Deliverable and acceptance text |
| `exclusions` | string[] | Explicit out of scope |

A critic packet adds the Actor Self Logic Review and Actor narrative to
exclusions (efficiency brief F-5).

### 5. Implementation context

| Field | Type | Description |
|---|---|---|
| `relevant_files` | string[] | Paths named in the brief |
| `callers` | string[] | Callers the worker must inspect |
| `interfaces` | string[] | Interfaces in play |
| `dependency_decisions` | string[] | Dependency bounds already decided |
| `known_traps` | string[] | HALT conditions and durability notes |

### 6. Verification

| Field | Type | Description |
|---|---|---|
| `commands` | string[] | Required gate commands |
| `behavioral_cases` | string | Red-first / behavioral cases |
| `oracle_requirements` | string[] | Live oracle needs |
| `evidence_destinations` | string[] | Ledger, pins, hand-back |

### 7. Permissions and resources

| Field | Type | Description |
|---|---|---|
| `authorized_actions` | string[] | What this role may do |
| `ownership_boundaries` | string[] | Paths that stay closed |
| `resource_limits` | string[] | Cargo cap, JVM, disk |
| `escalation_conditions` | string[] | When to HALT |

### 8. Handoff

| Field | Type | Description |
|---|---|---|
| `expected_output_fields` | string[] | Hand-back JSON keys |
| `unresolved_decisions` | string[] | Open questions |
| `dependency_consumers` | string[] | Who reads the hand-back |

Actor keys include `status`, `commits`, `gates`, `notes`. Critic keys include
`findings`, `coverage_attestation`, `dispositions`, `evidence`. Brief-declared
hand-back keys (for example ex25 `covered` / `stayed`) are kept.

## Checking archived packets

```
python3 scripts/sepmo_packet.py check <packet.md|packet.json> [--brief <md>]
python3 scripts/sepmo_packet.py diff <packet-a> <packet-b>
```

`check` validates the sidecar, the prefix and constraints, the task details and the recorded
commands. `diff` compares the task details of two packets.

pins: sepmo-e2/C-001, C-002
