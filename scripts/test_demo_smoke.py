import os
import unittest
from unittest.mock import patch

import demo_smoke


class DemoSmokeTest(unittest.TestCase):
    def test_selects_live_dashboard_test_when_restart_mode_is_inherited(self):
        with (
            patch.dict(os.environ, {"FROSTMQ_GUI_RESTART_TEST": "1"}),
            patch.object(demo_smoke.subprocess, "run") as run,
        ):
            demo_smoke.run_gui_test("1884")
            self.assertEqual("1", os.environ["FROSTMQ_GUI_RESTART_TEST"])

        run.assert_called_once()
        self.assertIn(
            "-Dtest=DashboardUiTest#liveFleetAlertsNavigationAndRendering",
            run.call_args.args[0],
        )
        environment = run.call_args.kwargs["env"]
        self.assertEqual("1", environment["FROSTMQ_GUI_TEST"])
        self.assertEqual("0", environment["FROSTMQ_GUI_RESTART_TEST"])
        self.assertEqual("1884", environment["FROSTMQ_GUI_PORT"])
