# map — python/repark-parity/tests/fixtures/

## Purpose

Checked-in test fixtures for the parity harness. Generated goldens stay under
`tests/goldens/` when those exist. This directory holds small, sanitized
inputs. No home-directory paths, no secrets.

## Contents


## Pointers

- Up: [../map.md](../map.md)

## Debug

| Symptom | First check |
|---|---|
| A fixture contains `$HOME` or `/home/` | Strip it; collector tests fail closed on secrets in fixtures |
