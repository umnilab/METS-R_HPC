"""Contact evidence distinguishes policy braking from physical blockage."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch

from scenic_integration.driving_diagnostics import DrivingDiagnostics


class DrivingDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "driving.jsonl"
        self.location = NS(x=1., y=0., z=0.)
        self.velocity = NS(x=0., y=0., z=0.)
        self.control = NS(throttle=.75, brake=0., steer=0.)
        transform = NS(location=self.location, rotation=NS(yaw=0., pitch=0., roll=0.))
        self.actor = NS(id=1, get_transform=Mock(return_value=transform),
                        get_location=Mock(return_value=self.location),
                        get_velocity=Mock(return_value=self.velocity),
                        get_control=Mock(return_value=self.control), apply_control=Mock())
        self.sensor = NS(listen=Mock(), stop=Mock(), destroy=Mock())
        self.snapshot = NS(frame=100, timestamp=NS(elapsed_seconds=50.))
        self.world = NS(get_snapshot=Mock(return_value=self.snapshot),
                        get_blueprint_library=lambda: NS(find=lambda name: name),
                        spawn_actor=Mock(return_value=self.sensor), tick=Mock())
        waypoint = NS(road_id=7, lane_id=-1, lane_width=3.5,
                      transform=NS(location=NS(x=0.,y=0.,z=0.),rotation=NS(yaw=0.)))
        self.road_map = NS(get_waypoint=Mock(return_value=waypoint))
        self.simulation = NS(carla_world=self.world, map=self.road_map)
        self.carla = NS(Transform=lambda: "identity transform")
        self.audit = DrivingDiagnostics(self.path, sample_hz=5.)
        self.addCleanup(self.audit.close)
        self.audit.attach(self.simulation, self.actor, self.carla)

    def sample(self, seconds):
        self.snapshot.frame = 100 + round(seconds*20)
        self.snapshot.timestamp.elapsed_seconds = 50. + seconds
        self.audit.sample(seconds)

    def contact(self, seconds=0, *, location=None):
        callback = self.sensor.listen.call_args.args[0]
        event = NS(frame=100+round(seconds*20), timestamp=50.+seconds,
                   other_actor=NS(id=2,type_id="static.prop.streetlight"),
                   normal_impulse=NS(x=50.,y=0.,z=0.))
        if location is not None:
            event.transform = NS(location=location)
        callback(event)

    def test_throttle_without_contact_is_not_reported_as_collision(self):
        self.sample(5.)
        self.assertFalse(self.audit.collision_blocked)
        self.assertEqual(self.audit.summary()["stationary_with_throttle_s"],5.)
        self.assertEqual(self.audit.summary()["collision_events"],0)
        self.world.tick.assert_not_called()
        self.actor.apply_control.assert_not_called()

    def test_contact_plus_sustained_immobility_detects_blockage_and_recovery(self):
        self.contact()
        self.sample(1.)
        self.assertFalse(self.audit.collision_blocked)
        self.sample(2.1)
        self.assertTrue(self.audit.collision_blocked)
        self.control.throttle = 0.
        self.control.brake = 1.
        self.sample(3.)
        self.assertFalse(self.audit.collision_blocked)
        self.assertTrue(self.audit.summary()["ever_collision_blocked"])
        self.audit.close()
        records=[json.loads(line) for line in self.path.read_text().splitlines()]
        contact=next(row for row in records if row["type"]=="collision")
        self.assertEqual(contact["other_actor_type"],"static.prop.streetlight")
        self.assertEqual(contact["ego_location_source"],"cached_actor_pose_at_event_frame")
        self.assertEqual(contact["ego_location_carla_frame"],100)
        self.assertEqual(records[-1]["type"],"summary")

    def test_delayed_collision_uses_cached_event_frame_instead_of_callback_actor_pose(self):
        self.location.x = 20.
        self.contact(location=NS(x=1.,y=0.,z=0.))
        self.sample(2.1)
        self.assertFalse(self.audit.collision_blocked)
        self.actor.get_location.assert_not_called()
        self.audit.close()
        records=[json.loads(line) for line in self.path.read_text().splitlines()]
        contact=next(row for row in records if row["type"]=="collision")
        self.assertEqual(contact["ego_location"],dict(x=1.,y=0.,z=0.))
        self.assertEqual(contact["ego_location_source"],"cached_actor_pose_at_event_frame")
        self.assertEqual(contact["ego_location_carla_frame"],100)
        self.assertEqual(contact["raw_event_transform"]["location"],dict(x=1.,y=0.,z=0.))

    def test_rebased_event_uses_absolute_state_pose_for_blockage_evidence(self):
        self.location.x, self.location.y = -1135.78, 3689.35
        self.audit.sample(0., force=True)
        self.contact(location=NS(x=-135.78,y=689.35,z=0.))
        self.sample(2.1)
        self.assertTrue(self.audit.collision_blocked)
        self.actor.get_location.assert_not_called()
        self.world.tick.assert_not_called()
        self.actor.apply_control.assert_not_called()
        self.audit.close()
        records=[json.loads(line) for line in self.path.read_text().splitlines()]
        contact=next(row for row in records if row["type"]=="collision")
        self.assertEqual(contact["ego_location"],dict(x=-1135.78,y=3689.35,z=0.))
        self.assertEqual(contact["raw_event_transform"]["location"],dict(x=-135.78,y=689.35,z=0.))
        self.assertEqual(contact["ego_location_source"],"cached_actor_pose_at_event_frame")
        self.assertIn("offset unverified",contact["raw_event_transform_coordinates"])

    def test_uncached_event_falls_back_to_absolute_delivery_pose_with_unknown_frame(self):
        self.location.x, self.location.y = -1135.78, 3689.35
        self.contact(seconds=.05, location=NS(x=-135.78,y=689.35,z=0.))
        self.actor.get_location.assert_called_once_with()
        self.audit.close()
        records=[json.loads(line) for line in self.path.read_text().splitlines()]
        contact=next(row for row in records if row["type"]=="collision")
        self.assertEqual(contact["carla_frame"],101)
        self.assertEqual(contact["ego_location"],dict(x=-1135.78,y=3689.35,z=0.))
        self.assertEqual(contact["ego_location_source"],"callback_actor_location")
        self.assertIsNone(contact["ego_location_carla_frame"])
        self.assertEqual(contact["raw_event_transform"]["location"]["x"],-135.78)

    def test_policy_pose_history_is_bounded_and_requires_an_exact_frame(self):
        with patch("scenic_integration.driving_diagnostics._POSE_HISTORY_LIMIT",3):
            for frame in range(101,106):
                self.location.x = float(frame)
                self.audit._emit_policy({"type":"policy","carla_frame":float(frame)})
        self.assertEqual(list(self.audit._actor_locations_by_frame),[103,104,105])
        self.location.x = 500.
        self.contact(seconds=.25, location=NS(x=-895.,y=-3000.,z=0.))
        self.actor.get_location.assert_not_called()
        self.contact(seconds=.10, location=NS(x=-898.,y=-3000.,z=0.))
        self.actor.get_location.assert_called_once_with()
        # Cache population reuses policy poses; no additional snapshots/ticks.
        self.world.get_snapshot.assert_called_once_with()
        self.world.tick.assert_not_called()
        self.audit.close()
        records=[json.loads(line) for line in self.path.read_text().splitlines()]
        contacts=[row for row in records if row["type"]=="collision"]
        self.assertEqual(contacts[0]["ego_location"]["x"],105.)
        self.assertEqual(contacts[0]["ego_location_carla_frame"],105)
        self.assertEqual(contacts[1]["ego_location"]["x"],500.)
        self.assertIsNone(contacts[1]["ego_location_carla_frame"])

    def test_collision_ahead_of_sampled_world_time_does_not_explain_prior_stop(self):
        self.contact(seconds=4., location=NS(x=1.,y=0.,z=0.))
        self.sample(2.1)
        self.assertFalse(self.audit.collision_blocked)
        self.sample(4.)
        self.assertTrue(self.audit.collision_blocked)

    def test_old_contact_at_another_location_does_not_explain_new_stop(self):
        self.contact()
        self.location.x += 20
        self.sample(5.)
        self.assertFalse(self.audit.collision_blocked)

    def test_collision_then_braking_is_not_commanded_throttle_blockage(self):
        self.contact()
        self.control.throttle, self.control.brake = 0.,1.
        self.sample(5.)
        self.assertFalse(self.audit.collision_blocked)
        self.assertEqual(self.audit.summary()["stationary_with_throttle_s"],0.)

    def test_close_restores_hook_and_destroys_sensor_even_if_stop_fails(self):
        restore=Mock()
        with patch("scenic_integration.policy_diagnostics.install_policy_diagnostics",
                   return_value=restore) as install:
            self.audit.watch_policy(NS(),"minddrive_3b")
            emit=install.call_args.args[2]
            emit({"type":"policy","requested_control":{"throttle":.2}})
        self.sensor.stop.side_effect=RuntimeError("already stopped")
        self.audit.close()
        self.audit.close()
        restore.assert_called_once_with()
        self.sensor.destroy.assert_called_once_with()
        rows=[json.loads(line) for line in self.path.read_text().splitlines()]
        policy=next(row for row in rows if row["type"]=="policy")
        self.assertEqual(policy["ego_pose"]["location"]["x"],1.)
        self.assertEqual(self.audit.summary()["errors"]["collision_sensor_stop"]["count"],1)

    def test_failed_state_read_and_sensor_creation_are_reported(self):
        self.actor.get_velocity.side_effect=RuntimeError("expired actor")
        self.sample(1.)
        self.assertEqual(self.audit.summary()["errors"]["state"]["count"],1)
        other=DrivingDiagnostics(Path(self.directory.name)/"other.jsonl")
        self.addCleanup(other.close)
        self.world.spawn_actor.side_effect=RuntimeError("sensor unavailable")
        other.attach(self.simulation,self.actor,self.carla)
        self.assertEqual(other.summary()["collision_sensor"],"unavailable")


if __name__ == "__main__":
    unittest.main()
