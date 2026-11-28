"""Fleet host cards show the host's GPUs and NPUs (operator 2026-11-03).

The system watcher reports ``gpus_runtime`` (kind "gpu"/"npu", utilisation, memory,
temperature) and the static ``gpus`` spec; the card draws one chip per device and
an NPU chip when the host has one but reports no runtime metrics.
"""

import re
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
JS = (HERE / "static" / "dashboard.js").read_text()
CSS = (HERE / "static" / "dashboard.css").read_text()


def _body():
    return JS[JS.index("function accelChips(s)") : JS.index("// \u2500\u2500 end fleet model")]


class AcceleratorChips(unittest.TestCase):
    def test_card_renders_chips_from_the_host_spec(self):
        self.assertIn("accelChips(s)", JS)
        self.assertIn("gpus_runtime", _body())
        self.assertIn("s.gpus", _body())

    def test_npu_and_gpu_are_distinguished(self):
        self.assertIn("g.kind==='npu'?'NPU'", _body())
        self.assertIn("s.has_npu", _body())

    def test_untrusted_values_are_escaped(self):
        body = _body()
        self.assertIn("esc(full)", body)
        self.assertIn("esc(accelShort(", body)
        self.assertNotRegex(body, r"innerHTML\s*=")

    def test_full_text_is_in_the_title(self):
        self.assertIn('title="${esc(full)}"', _body())

    def test_chips_wrap_instead_of_clipping(self):
        rule = re.search(r"\.wc-accel\{([^}]*)\}", CSS)
        self.assertIsNotNone(rule)
        self.assertIn("flex-wrap:wrap", rule.group(1))
        self.assertIn("min-width:0", rule.group(1))
        self.assertRegex(CSS, r"\.acc-chip\{")

    def test_lspci_spec_lines_are_reduced_to_display_devices(self):
        body = _body()
        self.assertIn("specName", body)
        self.assertIn("VGA compatible controller|3D controller|Display controller", body)

    def test_spec_only_hosts_render_real_chips(self):
        import json, shutil, subprocess
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        prog = (
            "global.esc=v=>String(v??'');" + JS[JS.index("function accelShort"):JS.index("// \u2500\u2500 end fleet model")]
            + "const s={has_npu:true,capabilities:['npu'],gpus:["
              "{lspci:'00:02.0 VGA compatible controller: Intel Corporation Arrow Lake-S [Intel Graphics] (rev 06)'},"
              "{lspci:'80:14.5 Non-VGA unclassified device: Intel Corporation Device 7f2f (rev 10)'}]};"
              "process.stdout.write(JSON.stringify(accelChips(s)));"
        )
        res = subprocess.run(["node", "-e", prog], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        html = json.loads(res.stdout)
        self.assertEqual(html.count('class="acc-chip"'), 2, html)  # one GPU + one NPU, shared-SRAM device dropped
        self.assertIn("Arrow Lake-S", html)
        self.assertIn("Intel NPU", html)
        self.assertNotIn("7f2f", html)
        self.assertNotIn("00:02.0", html)


if __name__ == "__main__":
    unittest.main()
