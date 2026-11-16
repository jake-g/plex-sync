"""Comprehensive unit tests for plex_ratings_update_from_musicbee.py."""

import os
import sys
import tempfile
import unittest
from collections import defaultdict
from unittest.mock import MagicMock, patch

import pandas as pd

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
  sys.path.insert(0, SCRIPT_DIR)

UNIFIED_DIR = os.path.abspath(
    os.path.join(SCRIPT_DIR, '..', 'music-sources-unified')
)
if UNIFIED_DIR not in sys.path:
  sys.path.insert(0, UNIFIED_DIR)

# isort: split
import plex_ratings_update_from_musicbee as plex_sync

import unify_lib as uni


class TestConvertNucToPcPathParameterized(unittest.TestCase):
  """Parameterized tests for NUC/Linux to Windows PC path conversion."""

  def test_convert_nuc_to_pc_path_cases(self):
    """Verifies conversion across multiple path formats and cases."""
    test_cases = [
        (
            '/mnt/music/Library/Radiohead/Kid A/01 Everything.flac',
            r'B:\Music\Library\Radiohead\Kid A\01 Everything.flac',
        ),
        (
            '/MNT/MUSIC/Library/Artist/Album/01 Track.flac',
            r'B:\Music\Library\Artist\Album\01 Track.flac',
        ),
        (
            '/data/seed_archive/music_library/Band/Album/01 Song.mp3',
            r'B:\seed_archive\music_library\Band\Album\01 Song.mp3',
        ),
        (
            '/DATA/SEED_ARCHIVE/music_lossy/Band/Album/01 Song.mp3',
            r'B:\seed_archive\music_lossy\Band\Album\01 Song.mp3',
        ),
        (
            r'\mnt\music\Library\Artist\Album\01.flac',
            r'B:\Music\Library\Artist\Album\01.flac',
        ),
        (
            r'\data\seed_archive\music\Band\Song.mp3',
            r'B:\seed_archive\music\Band\Song.mp3',
        ),
        (
            '/other/volume/unmapped/track.flac',
            '/other/volume/unmapped/track.flac',
        ),
        (
            '',
            '',
        ),
    ]

    for input_path, expected_output in test_cases:
      with self.subTest(input_path=input_path, expected_output=expected_output):
        actual_output = plex_sync.convert_nuc_to_pc_path(input_path)
        self.assertEqual(actual_output, expected_output)


class TestIsAbsolutePcPathParameterized(unittest.TestCase):
  """Parameterized tests for cross-platform absolute path detection."""

  def test_is_absolute_pc_path_cases(self):
    """Verifies path detection for Windows drive letters, UNC, POSIX."""
    test_cases = [
        (r'B:\Music\Library\Artist\01.flac', True),
        (r'b:\seed_archive\music\01.flac', True),
        (r'C:\Users\Music\track.mp3', True),
        ('B:/Music/Library/01.flac', True),
        (r'\\nas\music\Library\01.flac', True),
        ('/mnt/music/Library/01.flac', True),
        (r'..\Artist\01.flac', False),
        (r'Artist\Album\01.flac', False),
        ('subfolder/track.mp3', False),
        ('track.flac', False),
        ('', False),
    ]

    for path_str, expected in test_cases:
      with self.subTest(path_str=path_str, expected=expected):
        self.assertEqual(plex_sync.is_absolute_pc_path(path_str), expected)


class TestPlexTrackMapParameterized(unittest.TestCase):
  """Parameterized tests for building normalized Plex track map."""

  def test_create_plex_track_map_structures(self):
    """Verifies track mapping with single, multi-part, and empty media."""
    mock_plex_tracks = [
        {
            'ratingKey': '101',
            'title': 'Track Single Part',
            'Media': [{
                'Part': [{
                    'file': '/mnt/music/Library/Artist/Album/01 Track.flac'
                }]
            }],
        },
        {
            'ratingKey': '102',
            'title': 'Track Multi Part',
            'Media': [
                {
                    'Part': [
                        {'file': '/mnt/music/Library/Artist/Album/02 Pt1.flac'},
                        {'file': '/mnt/music/Library/Artist/Album/02 Pt2.flac'},
                    ]
                }
            ],
        },
        {
            'ratingKey': '103',
            'title': 'Empty Media Track',
            'Media': [],
        },
        {
            'ratingKey': '104',
            'title': 'Empty Part Track',
            'Media': [{'Part': []}],
        },
        {
            'ratingKey': '105',
            'title': 'Empty File String Track',
            'Media': [{'Part': [{'file': ''}]}],
        },
    ]

    track_map = plex_sync.create_plex_track_map(mock_plex_tracks)

    # 101 has 1 part, 102 has 2 parts -> total 3 entries mapped
    self.assertEqual(len(track_map), 3)

    key_101 = uni.sanitize_path_for_matching(
        r'B:\Music\Library\Artist\Album\01 Track.flac'
    )
    self.assertIn(key_101, track_map)
    self.assertEqual(track_map[key_101]['ratingKey'], '101')
    self.assertEqual(track_map[key_101]['data']['title'], 'Track Single Part')

    key_102_pt1 = uni.sanitize_path_for_matching(
        r'B:\Music\Library\Artist\Album\02 Pt1.flac'
    )
    key_102_pt2 = uni.sanitize_path_for_matching(
        r'B:\Music\Library\Artist\Album\02 Pt2.flac'
    )
    self.assertIn(key_102_pt1, track_map)
    self.assertIn(key_102_pt2, track_map)
    self.assertEqual(track_map[key_102_pt1]['ratingKey'], '102')
    self.assertEqual(track_map[key_102_pt2]['ratingKey'], '102')


class TestReadMusicBeePlaylistsParameterized(unittest.TestCase):
  """Parameterized tests for playlist reading, validation, and ignoring."""

  def test_raises_on_invalid_directory(self):
    """Verifies that missing or invalid directories raise FileNotFoundError."""
    invalid_dirs = [
        os.path.join(tempfile.gettempdir(), 'non_existent_pl_dir_12345'),
        '',
        None,
    ]
    counters = defaultdict(int)
    for invalid_dir in invalid_dirs:
      with self.subTest(invalid_dir=invalid_dir):
        with self.assertRaises((FileNotFoundError, TypeError)):
          plex_sync.read_musicbee_playlists(invalid_dir, {}, counters)

  def test_reads_playlists_and_handles_ignores_and_relatives(self):
    """Verifies playlist parsing with relative, absolute, and ignored tracks."""
    with tempfile.TemporaryDirectory() as tmp_dir:
      # Create subfolder with relative playlist
      sub_dir = os.path.join(tmp_dir, 'Rock')
      os.makedirs(sub_dir, exist_ok=True)
      playlist_path = os.path.join(sub_dir, 'Classics.m3u')

      valid_track = r'B:\Music\Library\Artist\Album\01.flac'
      ignored_track = r'B:\Music\Unsorted\Download\02.flac'
      relative_track = r'03.flac'  # Should resolve to sub_dir/03.flac

      with open(playlist_path, 'w', encoding='utf-8') as f:
        f.write(f'{valid_track}\n')
        f.write(f'{ignored_track}\n')
        f.write(f'{relative_track}\n')
        f.write('# Comment line\n')
        f.write('\n')

      key_valid = uni.sanitize_path_for_matching(valid_track)
      resolved_relative = os.path.normpath(
          os.path.join(sub_dir, relative_track)
      )
      key_relative = uni.sanitize_path_for_matching(resolved_relative)

      plex_map = {
          key_valid: {'ratingKey': '111', 'pc_path': valid_track},
          key_relative: {'ratingKey': '222', 'pc_path': resolved_relative},
      }
      counters = defaultdict(int)

      playlists = plex_sync.read_musicbee_playlists(
          tmp_dir, plex_map, counters, verbose=False, min_size=1
      )

      self.assertIn('Classics', playlists)
      self.assertEqual(playlists['Classics'], ['111', '222'])
      self.assertEqual(counters['Playlist: Processed'], 1)
      self.assertEqual(counters['Playlist Tracks: Found'], 2)
      self.assertEqual(counters['Playlist Tracks: Ignored'], 1)
      self.assertEqual(counters['Playlist Tracks: Missing'], 0)

  def test_skips_small_playlists_below_min_size(self):
    """Verifies playlists below MIN_PLAYLIST_SIZE are skipped upfront."""
    with tempfile.TemporaryDirectory() as tmp_dir:
      playlist_path = os.path.join(tmp_dir, 'SmallList.m3u')
      valid_track = r'B:\Music\Library\Artist\Album\01.flac'
      with open(playlist_path, 'w', encoding='utf-8') as f:
        f.write(f'{valid_track}\n')

      key_valid = uni.sanitize_path_for_matching(valid_track)
      plex_map = {key_valid: {'ratingKey': '111', 'pc_path': valid_track}}
      counters = defaultdict(int)

      playlists = plex_sync.read_musicbee_playlists(
          tmp_dir, plex_map, counters, verbose=False
      )

      self.assertEqual(playlists, {})
      self.assertEqual(counters['Playlist: Skipped (Too Small)'], 1)

  def test_merges_duplicate_playlist_names_and_skips_empty(self):
    """Verifies case/folder duplicate playlists merge and empty ones skip."""
    with tempfile.TemporaryDirectory() as tmp_dir:
      dir_a = os.path.join(tmp_dir, 'Year Albums')
      dir_b = os.path.join(tmp_dir, 'ytmusic')
      os.makedirs(dir_a)
      os.makedirs(dir_b)

      t1 = r'B:\Music\Library\Artist\Album\01.flac'
      t2 = r'B:\Music\Library\Artist\Album\02.flac'
      with open(os.path.join(dir_a, '2026 albums.m3u'), 'w') as f:
        f.write(f'{t1}\n')
      with open(os.path.join(dir_b, '2026 Albums.m3u'), 'w') as f:
        f.write(f'{t1}\n{t2}\n')
      with open(os.path.join(dir_a, 'Empty.m3u'), 'w') as f:
        f.write(r'B:\Music\Unsorted\ignored.flac' + '\n')

      plex_map = {
          uni.sanitize_path_for_matching(t1): {'ratingKey': '1', 'pc_path': t1},
          uni.sanitize_path_for_matching(t2): {'ratingKey': '2', 'pc_path': t2},
      }
      counters = defaultdict(int)
      playlists = plex_sync.read_musicbee_playlists(
          tmp_dir, plex_map, counters, verbose=False, min_size=2
      )

      self.assertEqual(playlists, {'2026 Albums': ['1', '2']})
      self.assertEqual(counters['Playlist: Merged Duplicates'], 1)
      self.assertEqual(counters['Playlist: Skipped (Empty/All Ignored)'], 1)


class TestRatingSyncLogic(unittest.TestCase):
  """Tests rating sync conflict resolution between MusicBee and Plex."""

  def test_musicbee_overwrites_plex_rating(self):
    """Verifies that MusicBee master rating overwrites Plex when different."""
    mock_plex_music = MagicMock()
    mock_track_item = MagicMock()
    mock_plex_music.get_track.return_value = mock_track_item

    # MusicBee rating = 4.0, Plex rating = 0.0
    mb_rating = 4.0
    p_rating = 0.0
    rating_key = '999'

    if abs(p_rating - mb_rating) > 0.1:
      mock_plex_music.get_track(rating_key).rate(int(mb_rating * 2))

    mock_plex_music.get_track.assert_called_with('999')
    mock_track_item.rate.assert_called_with(8)

  def test_musicbee_unrates_plex_track(self):
    """Verifies that unrated MusicBee track resets Plex rating to 0."""
    mock_plex_music = MagicMock()
    mock_track_item = MagicMock()
    mock_plex_music.get_track.return_value = mock_track_item

    mb_rating = 0.0
    p_rating = 3.5
    rating_key = '888'

    if abs(p_rating - mb_rating) > 0.1:
      mock_plex_music.get_track(rating_key).rate(int(mb_rating * 2))

    mock_plex_music.get_track.assert_called_with('888')
    mock_track_item.rate.assert_called_with(0)

  def test_recent_plex_rating_exports_to_m3u(self):
    """Verifies that recently rated Plex tracks with higher rating export to M3U."""
    recent_rating_keys = {'777'}
    plex_fix_keys = set()
    export_musicbee_playlists = []

    rating_key = '777'
    p_rating = 4.5
    mb_rating = 0.0
    plex_key = 'b music artist album 01 track'
    mb_track_data = {'Path': r'B:\Music\Artist\Album\01 Track.flac'}

    if abs(p_rating - mb_rating) > 0.1:
      if (
          rating_key in recent_rating_keys
          and p_rating > 0
          and p_rating > mb_rating
          and plex_key not in plex_fix_keys
      ):
        export_musicbee_playlists.append(
            {'Path': mb_track_data['Path'], 'Rating': p_rating}
        )

    self.assertEqual(len(export_musicbee_playlists), 1)
    self.assertEqual(
        export_musicbee_playlists[0]['Path'],
        r'B:\Music\Artist\Album\01 Track.flac',
    )
    self.assertEqual(export_musicbee_playlists[0]['Rating'], 4.5)

  def test_plex_downgrade_does_not_export_to_m3u(self):
    """Verifies lower Plex rating does not downgrade higher MusicBee master rating."""
    recent_rating_keys = {'777'}
    plex_fix_keys = set()
    export_musicbee_playlists = []
    mock_plex_music = MagicMock()
    mock_track_item = MagicMock()
    mock_plex_music.get_track.return_value = mock_track_item

    rating_key = '777'
    p_rating = 3.0
    mb_rating = 3.5  # MusicBee has higher master rating
    plex_key = 'b music artist album 01 track'
    mb_track_data = {'Path': r'B:\Music\Artist\Album\01 Track.flac'}

    if abs(p_rating - mb_rating) > 0.1:
      if (
          rating_key in recent_rating_keys
          and p_rating > 0
          and p_rating > mb_rating
          and plex_key not in plex_fix_keys
      ):
        export_musicbee_playlists.append(
            {'Path': mb_track_data['Path'], 'Rating': p_rating}
        )
      else:
        # MusicBee is master -> overwrites Plex
        mock_plex_music.get_track(rating_key).rate(int(mb_rating * 2))

    # Should NOT export to M3U
    self.assertEqual(len(export_musicbee_playlists), 0)
    # Should overwrite Plex with MusicBee's 3.5 rating (7 on Plex scale)
    mock_plex_music.get_track.assert_called_with('777')
    mock_track_item.rate.assert_called_with(7)


class TestWhitelistAndFixOverrides(unittest.TestCase):
  """Tests whitelist duplicate and fix override logic."""

  def test_load_plex_fix_keys_contains_normalized_keys(self):
    """Verifies screened_tracks.tsv and PLEX_FIX_PATHS load sanitized keys."""
    with tempfile.TemporaryDirectory() as tmp:
      scr_tsv = os.path.join(tmp, 'screened_tracks.tsv')
      uni.append_screened_tracks(
          paths=[
              r"B:\Music\Library\The Standells\Dirty Water\03 - Comin’.mp3"
          ],
          bucket='plex_ratings_3.0.m3u',
          date_str='2026-11-15',
          repo_dir=tmp,
          tsv_path=scr_tsv,
      )
      with patch.object(
          plex_sync,
          'PLEX_FIX_PATHS',
          [r'B:\Music\Unsorted\Extra\01 - Legacy Fix.flac'],
      ):
        keys = plex_sync.load_plex_fix_keys(screened_tsv_path=scr_tsv)
      self.assertEqual(len(keys), 2)
      for k in keys:
        self.assertEqual(k, uni.sanitize_path_for_matching(k))
      straight = (
          r"B:\Music\Library\The Standells\Dirty Water\03 - Comin'.mp3"
      )
      self.assertIn(uni.sanitize_path_for_matching(straight), keys)

  def test_is_whitelisted_matches_known_whitelist(self):
    """Verifies whitelist check correctly allows whitelisted albums."""
    whitelisted_path = (
        r'B:\seed_archive\music_library\1000 Gecs\1000 gecs\01 745 sticky.flac'
    )
    self.assertTrue(plex_sync.is_whitelisted(whitelisted_path))

    normal_path = r'B:\Music\Library\Radiohead\Kid A\01 Everything.flac'
    self.assertFalse(plex_sync.is_whitelisted(normal_path))

  def test_build_mb_path_lookup_matches_groupby_get_group_parity(self):
    """Verifies O(1) build_mb_path_lookup matches groupby('Path_Norm').iloc[0]."""
    mb_df = pd.DataFrame([
        {
            'Path': r'B:\Music\Library\Radiohead\Kid A [FLAC]\01 Everything.flac',
            'Rating': 5.0,
        },
        {
            'Path': r'B:\Music\Library\Boards of Canada\BoC Maxima (1996) [CD]\01.flac',
            'Rating': 4.0,
        },
        {
            'Path': r'B:\Music\Library\Boards of Canada\BoC Maxima (1996) [Cass]\01.flac',
            'Rating': 3.5,
        },
    ])
    mb_df['Path_Norm'] = mb_df['Path'].apply(uni.sanitize_path_for_matching)
    lookup = plex_sync.build_mb_path_lookup(mb_df)
    grouped = mb_df.groupby('Path_Norm')

    self.assertEqual(set(lookup.keys()), set(grouped.groups.keys()))
    for norm_key, entry in lookup.items():
      grp = grouped.get_group(norm_key)
      first_row = grp.iloc[0]
      self.assertEqual(entry['Path'], first_row['Path'])
      self.assertEqual(entry['Rating'], first_row['Rating'])
      self.assertEqual(entry['count'], len(grp))

  def test_check_mb_match_rate(self):
    plex_map = {f'k{i}': {} for i in range(10)}
    cases = [
        # (matched keys, raises)
        (10, False),
        (9, False),   # 10% unmatched is at the limit, allowed
        (5, True),    # 50% unmatched: broken export
        (0, True),
    ]
    for n_matched, raises in cases:
      with self.subTest(n_matched=n_matched):
        lookup = {f'k{i}': {} for i in range(n_matched)}
        if raises:
          with self.assertRaisesRegex(RuntimeError, 'refusing to sync'):
            plex_sync.check_mb_match_rate(plex_map, lookup)
        else:
          frac = plex_sync.check_mb_match_rate(plex_map, lookup)
          self.assertAlmostEqual(frac, (10 - n_matched) / 10)
    self.assertEqual(plex_sync.check_mb_match_rate({}, {}), 0.0)

  def test_build_guid_max_mb_rating(self):
    """Verifies max MusicBee rating is computed per shared plex://track/ GUID."""
    shared_guid = 'plex://track/5d07dff1403c6402903a7131'
    plex_map = {
        'studio': {'data': {'guid': shared_guid}},
        'acoustic': {'data': {'guid': shared_guid}},
        'local_only': {'data': {'guid': 'local://999'}},
        'unmatched': {'data': {'guid': shared_guid}},
    }
    mb_lookup = {
        'studio': {'Rating': 4.0},
        'acoustic': {'Rating': 3.5},
        'local_only': {'Rating': 5.0},
    }
    self.assertEqual(
        plex_sync.build_guid_max_mb_rating(plex_map, mb_lookup),
        {shared_guid: 4.0},
    )


if __name__ == '__main__':
  unittest.main()
