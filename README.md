# Plex Sync

Sync ratings and playlists from MusicBee to Plex.

## Overview

This module provides scripts to synchronize track ratings and playlists from a local MusicBee library to a Plex media server. It ensures that your ratings and playlists are consistent across both platforms.

## Scripts

### 1. `plex_ratings_update_from_musicbee.py`

Syncs ratings and playlists from MusicBee to Plex.

- **Features**:
  - Updates track ratings in Plex based on MusicBee data (propagating max MusicBee rating across shared `plex://track/` GUIDs).
  - Protects recently rated tracks in Plex from being overwritten (`RECENTLY_RATED_LIMIT`), exporting unscreened conflicts to `../music-sources-unified/m3u/plex_ratings_*.m3u` and auto-removing resolved `.m3u` files.
  - Excludes already-screened tracks and applies live `ScreenedRating` overrides from the shared `../music-sources-unified/tsvs/screened_tracks.tsv` ledger.
  - Syncs playlists from MusicBee to Plex and merges case/folder duplicates.
  - Option to delete small playlists (`MIN_PLAYLIST_SIZE`) and `--dry-run` preview mode.
- **Usage**:

    ```bash
    python plex_ratings_update_from_musicbee.py
    python plex_ratings_update_from_musicbee.py --dry-run --no-playlists
    python plex_ratings_update_from_musicbee.py --mark-screened ../music-sources-unified/m3u/plex_ratings_3.0.m3u
    ```

- **Configuration**:
  - Edit variables in the script or pass CLI flags (`--dry-run`, `--no-playlists`, `--mark-screened`).

## Shared Library

- `plex_lib.py`: Library for interacting with Plex API (PlexMusic class).
- `../music-sources-unified/unify_lib.py`: Shared library for path normalization and `screened_tracks.tsv` ledger helpers.

## Authentication

Ensure `auth.py` contains your Plex credentials:

```python
PLEX_TOKEN = 'your_token'
PLEX_SERVER_URL = 'http://your_server:port'
```

## Setup Requirements

### MusicBee Export Plugin

The synchronization relies on exported databases and playlists from your MusicBee library. 

To export your library as a CSV/TSV, you must install the **[Additional Tagging & Reporting Tools](https://getmusicbee.com/forum/index.php?topic=3833.0)** plugin by boroda. 
This plugin adds a "Library reports" command, which allows you to export your entire database as a CSV/TSV file (e.g., `musicbee_library.tsv`).

You will also need to use MusicBee's playlist export ability to export your playlists as `.m3u` or `.csv` files so the script can parse them.

## Setup

1. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

## Tests

To run the unit tests:

```bash
python plex_lib_tests.py
python plex_ratings_update_from_musicbee_tests.py
```

## Highlight Changelog

- **Nov 2026**: Unified Plex rating conflict overrides into shared `tsvs/screened_tracks.tsv`, added `--mark-screened`, and fixed shared Plex GUID rating ping-pong
- **May 2026**: Modularized Plex directory with independent tests and CI workflows
- **Mar 2026**: Added functionality to clean up small playlists
- **Nov 2025**: Finalized 2-way rating and playlist synchronization between Plex and MusicBee
- **Aug 2024**: Transitioned from notebooks to dedicated Python scripts for Plex synchronization
- **Jun 2024**: Initial implementation of Plex Music API library and MusicBee rating sync
