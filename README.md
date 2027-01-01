# Plex Sync

Reusable Python wrapper around the Plex Music API (`plex_lib.py`).

## Overview

Reusable Python wrapper (`plex_lib.py`) around the Plex Music API. The MusicBee-to-Plex rating/playlist sync bridge (`plex_ratings_update_from_musicbee.py` and `run_plex_musicbee_sync.ps1`) lives in `../music-sources-unified/`.

## Bridge Scripts (Moved)

`plex_ratings_update_from_musicbee.py` (2-way MusicBee ↔ Plex rating/playlist sync) and `run_plex_musicbee_sync.ps1` now live in `../music-sources-unified/` alongside the other cross-service bridges. Run them from there (or via `make plex` from the root workspace).

## Shared Library

- `plex_lib.py`: Library for interacting with Plex API (`PlexMusic` class).

## Authentication

Ensure `auth.py` (gitignored) contains your Plex credentials:

```python
PLEX_TOKEN = 'your_token'
PLEX_SERVER_URL = 'http://your_server:port'
```

## Setup

1. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

## Tests

To run the unit tests:

```bash
python plex_lib_tests.py
```

## Highlight Changelog

- **Nov 2026**: Unified Plex rating conflict overrides into shared `tsvs/screened_tracks.tsv`, added `--mark-screened`, and fixed shared Plex GUID rating ping-pong
- **May 2026**: Modularized Plex directory with independent tests and CI workflows
- **Mar 2026**: Added functionality to clean up small playlists
- **Nov 2025**: Finalized 2-way rating and playlist synchronization between Plex and MusicBee
- **Aug 2024**: Transitioned from notebooks to dedicated Python scripts for Plex synchronization
- **Jun 2024**: Initial implementation of Plex Music API library and MusicBee rating sync
