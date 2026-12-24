import json
import os
import subprocess
import unittest

from foundry.runtime import child_environment, child_interpreter


class RuntimeTests(unittest.TestCase):
    def test_owned_process_handle_identifies_actual_interpreter_not_venv_redirector(self):
        process = subprocess.Popen(
            [
                child_interpreter(),
                "-c",
                "import os,json,confluent_kafka;print(json.dumps({'pid':os.getpid(),'client':confluent_kafka.version()}))",
            ],
            env=child_environment(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        stdout, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, stderr.decode())
        actual = json.loads(stdout)
        self.assertEqual(actual["pid"], process.pid)
        self.assertEqual(actual["client"], "2.14.2")


if __name__ == "__main__":
    unittest.main()
