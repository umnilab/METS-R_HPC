"""Road-loader cache invalidation, bounded lifetime, and descriptor semantics."""
import gc
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
import weakref

from scenic_integration.network_cache import install_network_cache


class NetworkCacheTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.source = self.root / "Town12.xodr"
        self.source.write_text("original map", encoding="utf-8")
        self.calls = []
        calls = self.calls

        class Network:
            pickledExt = ".snet"

            @classmethod
            def fromFile(cls, path, useCache=True, writeCache=True, **kwargs):
                data = Path(path).read_text(encoding="utf-8")
                calls.append((cls, path, useCache, writeCache, kwargs))
                if writeCache:
                    Path(path).with_suffix(cls.pickledExt).write_text("disk cache")
                return cls(data, kwargs)

            def __init__(self, data, options):
                self.data, self.options = data, options

        self.Network = Network
        self.original_descriptor = vars(Network)["fromFile"]
        self.hasher = Mock(side_effect=lambda value, digest_size: hashlib.blake2b(
            json.dumps(value, sort_keys=True).encode(), digest_size=digest_size).digest())

    def install(self, **kwargs):
        restore = install_network_cache(self.Network, options_hash=self.hasher, **kwargs)
        self.addCleanup(restore)
        return restore

    def test_reuses_resolved_path_options_and_newly_written_disk_cache(self):
        self.install()
        first = self.Network.fromFile(self.source, tolerance=.1, ref_points=20)
        self.assertIs(first, self.Network.fromFile(self.root / "." / self.source.name,
                                                 ref_points=20, tolerance=.1))
        self.assertEqual(len(self.calls), 1)
        self.hasher.assert_called_with({"ref_points": 20, "tolerance": .1}, digest_size=8)

    def test_source_and_disk_cache_changes_invalidate(self):
        self.install()
        original = self.Network.fromFile(self.source)
        self.source.write_text("changed map with different size")
        changed = self.Network.fromFile(self.source)
        self.assertIsNot(changed, original)
        self.assertEqual(changed.data, "changed map with different size")
        self.source.with_suffix(".snet").write_text("another disk cache")
        replacement = self.Network.fromFile(self.source)
        self.assertIsNot(replacement, changed)
        self.source.with_suffix(".snet").unlink()
        self.assertIsNot(self.Network.fromFile(self.source), replacement)
        self.assertEqual(len(self.calls), 4)

    def test_strict_write_flag_options_class_and_bypass(self):
        self.install(max_entries=8)
        first = self.Network.fromFile(self.source, writeCache=False)
        self.assertFalse(self.source.with_suffix(".snet").exists())
        written = self.Network.fromFile(self.source, writeCache=True)
        self.assertIsNot(first, written)
        self.assertTrue(self.source.with_suffix(".snet").is_file())
        changed = self.Network.fromFile(self.source, tolerance=.2)
        self.assertIsNot(changed, written)
        self.assertIsNot(self.Network.fromFile(self.source, useCache=False), written)
        self.assertIsNot(self.Network.fromFile(self.source, useCache=False), written)

        class SubNetwork(self.Network):
            pass

        subclass = SubNetwork.fromFile(self.source)
        self.assertIsInstance(subclass, SubNetwork)
        self.assertEqual(self.calls[-1][0], SubNetwork)
        self.assertIsNot(subclass, self.Network.fromFile(self.source))

    def test_non_xodr_inputs_keep_original_behavior(self):
        self.install()
        self.source.with_suffix(".snet").write_text("direct pickle path")
        path = self.source.with_suffix(".snet")
        self.Network.fromFile(path, writeCache=False)
        self.Network.fromFile(path, writeCache=False)
        self.assertEqual(len(self.calls), 2)
        self.hasher.assert_not_called()

    def test_lossy_options_digest_does_not_alias_different_values_or_types(self):
        self.hasher.side_effect = lambda value, digest_size: b"same digest"
        self.install(max_entries=6)
        values = (1, 1.0, "1", True)
        networks = [self.Network.fromFile(self.source, writeCache=False, tolerance=value)
                    for value in values]
        self.assertEqual(len({id(network) for network in networks}), 4)
        for value, network in zip(values, networks):
            self.assertIs(network, self.Network.fromFile(self.source, writeCache=False, tolerance=value))
        for _ in range(2):
            self.Network.fromFile(self.source, writeCache=False, custom=[1, 2])
        self.assertEqual(len(self.calls), 6)

    def test_lru_is_bounded_and_does_not_retain_evicted_networks(self):
        self.install(max_entries=2)
        paths = [self.root / f"map_{number}.xodr" for number in range(3)]
        for path in paths:
            path.write_text(path.name)
        first = self.Network.fromFile(paths[0], writeCache=False)
        reference = weakref.ref(first)
        second = self.Network.fromFile(paths[1], writeCache=False)
        self.assertIs(second, self.Network.fromFile(paths[1], writeCache=False))
        self.Network.fromFile(paths[2], writeCache=False)
        del first
        gc.collect()
        self.assertIsNone(reference())
        self.assertIs(second, self.Network.fromFile(paths[1], writeCache=False))
        self.Network.fromFile(paths[0], writeCache=False)
        self.assertEqual(len(self.calls), 4)

    def test_restores_exact_classmethod_and_releases_network(self):
        restore = self.install()
        network = self.Network.fromFile(self.source)
        reference = weakref.ref(network)
        del network
        restore()
        restore()
        gc.collect()
        self.assertIs(vars(self.Network)["fromFile"], self.original_descriptor)
        self.assertIsNone(reference())

    def test_restore_does_not_overwrite_later_hook(self):
        restore = self.install()
        replacement = classmethod(lambda cls, *args, **kwargs: None)
        self.Network.fromFile = replacement
        restore()
        self.assertIs(vars(self.Network)["fromFile"], replacement)

    def test_failed_or_disappeared_source_never_uses_stale_network(self):
        self.install()
        self.Network.fromFile(self.source)
        self.source.unlink()
        for _ in range(2):
            with self.assertRaises(FileNotFoundError):
                self.Network.fromFile(self.source)

    def test_changed_source_during_load_is_not_cached(self):
        original = self.original_descriptor
        calls = self.calls

        def changing_load(cls, path, **kwargs):
            network = original.__get__(None, cls)(path, **kwargs)
            Path(path).write_text("x" * (100 + len(calls)))
            return network

        self.Network.fromFile = classmethod(changing_load)
        self.install()
        first = self.Network.fromFile(self.source)
        self.assertIsNot(first, self.Network.fromFile(self.source))
        self.assertEqual(len(self.calls), 2)

    def test_invalid_capacity_is_rejected_before_patching(self):
        for capacity in (0, -1, True, 1.5):
            with self.subTest(capacity=capacity), self.assertRaises(ValueError):
                self.install(max_entries=capacity)
        self.assertIs(vars(self.Network)["fromFile"], self.original_descriptor)


class CachedDeserializationGCTests(unittest.TestCase):
    def setUp(self):
        previous = gc.isenabled()
        self.addCleanup(gc.enable if previous else gc.disable)
        gc.enable()
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.source = Path(self.directory.name) / "map.xodr"
        self.source.write_text("map")
        self.source.with_suffix(".snet").write_text("cached map")
        self.states = []
        states = self.states

        class Network:
            pickledExt = ".snet"
            failure = None

            @classmethod
            def fromFile(cls, path, useCache=True, writeCache=True, **kwargs):
                states.append(("fromFile", gc.isenabled()))
                if useCache:
                    try:
                        return cls.fromPickle(path)
                    except ValueError:
                        pass  # Simulate a stale disk cache requiring parsing.
                states.append(("parse", gc.isenabled()))
                return cls()

            @classmethod
            def fromPickle(cls, path):
                states.append(("fromPickle", gc.isenabled()))
                if cls.failure:
                    raise cls.failure
                return cls()

        self.Network = Network
        self.original_file = vars(Network)["fromFile"]
        self.original_pickle = vars(Network)["fromPickle"]
        self.restore = install_network_cache(Network, options_hash=lambda *args, **kwargs: b"options")
        self.addCleanup(self.restore)

    def test_pauses_only_deserialization_and_preserves_ram_cache(self):
        first = self.Network.fromFile(self.source, writeCache=False)
        self.assertTrue(gc.isenabled())
        self.assertIs(self.Network.fromFile(self.source, writeCache=False), first)
        self.assertEqual(self.states, [("fromFile", True), ("fromPickle", False)])
        self.restore()
        self.assertIs(vars(self.Network)["fromFile"], self.original_file)
        self.assertIs(vars(self.Network)["fromPickle"], self.original_pickle)

    def test_restores_disabled_gc_after_success_or_failure(self):
        gc.disable()
        self.Network.fromFile(self.source)
        self.assertFalse(gc.isenabled())
        self.Network.failure = RuntimeError("unpickling failed")
        with self.assertRaisesRegex(RuntimeError, "unpickling failed"):
            self.Network.fromPickle(self.source)
        self.assertFalse(gc.isenabled())

    def test_exception_restores_gc_and_failed_load_is_not_cached(self):
        self.Network.failure = RuntimeError("unpickling failed")
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, "unpickling failed"):
                self.Network.fromFile(self.source)
            self.assertTrue(gc.isenabled())
        self.assertEqual(self.states.count(("fromPickle", False)), 2)

    def test_invalid_cache_fallback_and_explicit_parse_keep_gc_enabled(self):
        self.Network.failure = ValueError("stale map digest")
        self.Network.fromFile(self.source)
        self.assertEqual(self.states, [("fromFile", True), ("fromPickle", False), ("parse", True)])
        self.states.clear()
        self.Network.fromFile(self.source, useCache=False)
        self.assertEqual(self.states, [("fromFile", True), ("parse", True)])
        self.assertTrue(gc.isenabled())

    def test_restore_preserves_a_later_pickle_hook(self):
        replacement = classmethod(lambda cls, *args, **kwargs: None)
        self.Network.fromPickle = replacement
        self.restore()
        self.assertIs(vars(self.Network)["fromPickle"], replacement)


if __name__ == "__main__":
    unittest.main()
