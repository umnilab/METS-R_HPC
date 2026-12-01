"""Output path failures must preserve existing files and explain recovery."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from demo.scenic_dashboard import main as scenic_dashboard


class DashboardPathTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    def symlink(self, link, target):
        try:
            link.symlink_to(target, target_is_directory=True)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"Creating symbolic links is unavailable: {exc}")

    def test_missing_output_is_allowed_without_creation_at_dashboard_startup(self):
        target = self.root / "output" / "scenic_dashboard"
        manager = scenic_dashboard.BatchManager(target, {})
        self.assertEqual(manager.output_dir, target.resolve())
        self.assertEqual(list(self.root.iterdir()), [])

    def test_existing_file_at_any_output_component_is_preserved(self):
        obstacle = self.root / "output"
        obstacle.write_text("keep this file", encoding="utf-8")
        for target in (obstacle, obstacle / "scenic_dashboard"):
            with self.subTest(target=target), self.assertRaisesRegex(ValueError, "not a directory.*--dashboard-dir"):
                scenic_dashboard.BatchManager(target, {})
        self.assertEqual(obstacle.read_text(encoding="utf-8"), "keep this file")

    def test_broken_link_is_reported_before_resolving_or_creating_target(self):
        target = self.root / "unavailable_mount" / "output"
        link = self.root / "output"
        self.symlink(link, target)
        with self.assertRaisesRegex(ValueError, "symbolic link.*missing or unavailable") as raised:
            scenic_dashboard.BatchManager(link / "scenic_dashboard", {})
        self.assertIn(str(link), str(raised.exception))
        self.assertTrue(link.is_symlink())
        self.assertFalse(target.parent.exists())

    def test_valid_directory_symlink_is_supported(self):
        target = self.root / "data"
        target.mkdir()
        link = self.root / "output"
        self.symlink(link, target)
        manager = scenic_dashboard.BatchManager(link / "scenic_dashboard", {})
        self.assertEqual(manager.output_dir, target / "scenic_dashboard")
        self.assertFalse((target / "scenic_dashboard").exists())

    def test_home_expansion_and_explicit_alternative_leave_obstacle_untouched(self):
        obstacle = self.root / "output"
        obstacle.write_text("keep", encoding="utf-8")
        alternative = self.root / "usable" / "scenic_dashboard"
        with patch.object(scenic_dashboard.Path, "expanduser", return_value=alternative):
            manager = scenic_dashboard.BatchManager("~/usable/scenic_dashboard", {})
        self.assertEqual(manager.output_dir, alternative)
        self.assertEqual(obstacle.read_text(encoding="utf-8"), "keep")

    def test_obstruction_added_after_page_opens_prevents_worker_launch(self):
        output = self.root / "output"
        manager = scenic_dashboard.BatchManager(output / "scenic_dashboard", {})
        output.write_text("keep", encoding="utf-8")
        with patch.object(scenic_dashboard.subprocess, "Popen") as launch:
            with self.assertRaisesRegex(ValueError, "--dashboard-dir"):
                manager.start({})
            launch.assert_not_called()
        self.assertEqual(manager.status()["state"], "idle")
        self.assertEqual(output.read_text(encoding="utf-8"), "keep")

    def test_session_subdirectory_obstruction_is_actionable(self):
        output = self.root / "output"
        output.mkdir()
        (output / "sessions").write_text("keep", encoding="utf-8")
        manager = scenic_dashboard.BatchManager(output, {})
        with patch.object(scenic_dashboard.subprocess, "Popen") as launch:
            with self.assertRaisesRegex(ValueError, "sessions.*--dashboard-dir"):
                manager.start({})
            launch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
