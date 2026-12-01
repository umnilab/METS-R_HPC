"""Canonical background update frequency and old saved-configuration migration."""
from copy import deepcopy
import unittest

from demo.scenic_dashboard.main import default_config, validate_config


class BackgroundFrequencyConfigTests(unittest.TestCase):
    def test_default_and_fractional_frequency_are_canonical(self):
        self.assertEqual(default_config()['scenic']['background_tracking_hz'], -1)
        self.assertNotIn('track_all_background_vehicles', default_config()['scenic'])
        config = validate_config({'scenic': {'background_tracking_hz': 2.75}})
        self.assertEqual(config['scenic']['background_tracking_hz'], 2.75)
        self.assertNotIn('track_all_background_vehicles', config['scenic'])
        self.assertEqual(validate_config(config), config)

    def test_invalid_frequencies_are_rejected(self):
        for value in (0, -0.5, -2, -1 + 1e-12, -1 - 1e-12, True, False, None,
                      '1', '-1', [], float('nan'), float('inf'), -float('inf'), 20.01):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'background_tracking_hz'):
                validate_config({'scenic': {'background_tracking_hz': value}})

    def test_exact_off_sentinel_is_valid_and_round_trips(self):
        for value in (-1, -1.0):
            with self.subTest(value=value):
                config = validate_config({'scenic': {'background_tracking_hz': value}})
                self.assertEqual(config['scenic']['background_tracking_hz'], -1)
                self.assertEqual(validate_config(config), config)

    def test_upper_bound_tracks_simulation_timestep(self):
        raw = {'scenic': {'timestep': .2, 'ego_controller': 'autopilot', 'security_scenario': 'none',
                          'background_tracking_hz': 5},
               'connection': {'metsr_client_timestep': .2}}
        self.assertEqual(validate_config(raw)['scenic']['background_tracking_hz'], 5)
        raw['scenic']['background_tracking_hz'] = 5.0001
        with self.assertRaisesRegex(ValueError, 'at most 5'):
            validate_config(raw)

    def test_legacy_true_uses_tick_rate_and_false_uses_default_without_mutating_input(self):
        for legacy, expected in ((True, 10), (False, -1)):
            raw = {'scenic': {'track_all_background_vehicles': legacy, 'timestep': .1,
                              'ego_controller': 'autopilot', 'security_scenario': 'none'},
                   'connection': {'metsr_client_timestep': .1}}
            before = deepcopy(raw)
            config = validate_config(raw)
            self.assertEqual(config['scenic']['background_tracking_hz'], expected)
            self.assertNotIn('track_all_background_vehicles', config['scenic'])
            self.assertEqual(raw, before)

    def test_equivalent_mixed_settings_are_accepted_but_conflicts_are_explicit(self):
        for legacy, frequency in ((True, 20), (False, -1), (False, -1.0)):
            config = validate_config({'scenic': {'track_all_background_vehicles': legacy,
                                                'background_tracking_hz': frequency}})
            self.assertEqual(config['scenic']['background_tracking_hz'], frequency)
            self.assertNotIn('track_all_background_vehicles', config['scenic'])
        for legacy, frequency in ((True, 1), (True, -1), (False, 20), (False, .01)):
            with self.subTest(legacy=legacy), self.assertRaisesRegex(ValueError, 'conflicts with legacy'):
                validate_config({'scenic': {'track_all_background_vehicles': legacy,
                                           'background_tracking_hz': frequency}})

    def test_invalid_mixed_setting_does_not_become_equivalent_off_by_tolerance(self):
        for value in (-1 + 1e-12, -1 - 1e-12, 0, -0.5):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'background_tracking_hz'):
                validate_config({'scenic': {'track_all_background_vehicles': False,
                                           'background_tracking_hz': value}})

    def test_legacy_tracking_migration_preserves_existing_legacy_demand_migration(self):
        config = validate_config({'scenic': {'track_all_background_vehicles': False, 'num_commuters': 12}})
        self.assertEqual(config['scenic']['background_tracking_hz'], -1)
        self.assertIsNone(config['scenic']['mobility_demand_rate'])
        self.assertEqual(config['scenic']['num_commuters'], 12)


if __name__ == '__main__':
    unittest.main()
