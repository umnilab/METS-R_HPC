"""Static map reuse must not cache mutable world state or mix CARLA servers."""
from types import SimpleNamespace
import unittest

from scenic_integration.carla_map_cache import install_carla_map_cache


class CarlaMapCacheTests(unittest.TestCase):
    def setUp(self):
        class World:
            def __init__(self, owner):
                self.owner, self.id = owner, owner.episode

            def get_map(self, *args, **kwargs):
                self.owner.map_reads += 1
                if self.owner.fail:
                    raise RuntimeError("map unavailable")
                return self.owner.map

        class Client:
            def __init__(self):
                self.episode = 1
                self.map = object()
                self.map_reads = self.world_reads = 0
                self.fail = False

            def get_world(self):
                self.world_reads += 1
                return World(self)

            def load_world(self, name):
                self.episode += 1
                self.map = object()
                return self.get_world()

            def reload_world(self):
                return self.load_world("same town")

            def generate_opendrive_world(self, text):
                return self.load_world("generated")

        self.module = SimpleNamespace(Client=Client, World=World)
        self.client = Client()
        self.restore = install_carla_map_cache(self.module, self.client)
        self.addCleanup(self.restore)

    def test_native_map_reused_across_world_handles_but_world_calls_are_fresh(self):
        first, second = self.client.get_world(), self.client.get_world()
        self.assertIsNot(first, second)
        self.assertIsInstance(first, self.module.World)
        self.assertIs(first.get_map(), second.get_map())
        self.assertIs(first.get_map(), self.client.map)
        self.assertEqual(self.client.world_reads, 2)
        self.assertEqual(self.client.map_reads, 1)
        self.assertEqual(self.restore.stats["hits"], 2)

    def test_same_episode_on_other_server_and_unregistered_world_do_not_hit(self):
        self.client.get_world().get_map()
        other = self.module.Client()
        first, second = other.get_world(), other.get_world()
        self.assertIs(first.get_map(), other.map)
        self.assertIs(second.get_map(), other.map)
        self.assertEqual(other.map_reads, 2)
        unregistered = self.module.World(self.client)
        unregistered.get_map()
        unregistered.get_map()
        self.assertEqual(self.client.map_reads, 3)

    def test_changed_episode_and_all_explicit_loads_invalidate(self):
        old = self.client.get_world().get_map()
        for name, args in (("load_world", ("Town12",)), ("reload_world", ()),
                           ("generate_opendrive_world", ("xml",))):
            new = getattr(self.client, name)(*args).get_map()
            self.assertIsNot(new, old)
            old = new
        self.client.episode += 1
        self.client.map = object()
        self.assertIsNot(self.client.get_world().get_map(), old)
        self.assertEqual(self.client.map_reads, 5)
        self.assertEqual(self.restore.stats["invalidations"], 4)

    def test_failed_map_load_is_not_cached_and_nonstandard_args_bypass_cache(self):
        world = self.client.get_world()
        self.client.fail = True
        with self.assertRaisesRegex(RuntimeError, "map unavailable"):
            world.get_map()
        self.client.fail = False
        world.get_map()
        world.get_map(refresh=True)
        world.get_map()
        self.assertEqual(self.client.map_reads, 3)
        self.assertEqual(self.restore.stats["misses"], 2)
        self.assertEqual(self.restore.stats["hits"], 1)

    def test_preflight_map_can_seed_cache_without_another_download(self):
        self.restore()
        world = self.client.get_world()
        cached_map = world.get_map()
        restore = install_carla_map_cache(self.module, self.client, world=world, world_map=cached_map)
        self.addCleanup(restore)
        self.assertIs(self.client.get_world().get_map(), cached_map)
        self.assertEqual(self.client.map_reads, 1)
        self.assertEqual(restore.stats["misses"], 0)

    def test_restore_is_idempotent_and_unsupported_classes_fall_back(self):
        self.client.get_world().get_map()
        self.restore()
        self.restore()
        self.client.get_world().get_map()
        self.client.get_world().get_map()
        self.assertEqual(self.client.map_reads, 3)
        restore = install_carla_map_cache(SimpleNamespace(), self.client)
        self.assertFalse(restore.stats["enabled"])
        restore()

    def test_many_transient_world_handles_keep_only_bounded_registrations(self):
        oldest = self.client.get_world()
        oldest.get_map()
        for _ in range(40):
            self.client.get_world().get_map()
        self.assertEqual(self.client.map_reads, 1)
        oldest.get_map()  # Evicted handles take the ordinary native path.
        self.assertEqual(self.client.map_reads, 2)


if __name__ == "__main__":
    unittest.main()
