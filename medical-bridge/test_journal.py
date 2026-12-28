import base64
import os
from pathlib import Path
import tempfile
import unittest
from cryptography.exceptions import InvalidTag
from journal import Journal


class TestSpool(unittest.TestCase):
    def test_long_recording(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"long.db"
            key = os.urandom(32)
            j = Journal(path,key,"test","long")
            try:
                for i in range(1001):
                    j.append(bytes(3200))
                for i in range(9000):
                    j.append(bytes(2))
                j.append(b"ab")
                j.stop([])
            finally:
                j.db.close()
            j = Journal(path,key,"test","long")
            try:
                self.assertEqual(j.chunk(10001)["first"], 1001*1600+9000)
                self.assertEqual(j.chunk(10001)["pcm"], "YWI=")
                self.assertEqual(j.end["samples"], 1001*1600+9001)
            finally:
                j.db.close()

    def test_restart_and_protection(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"s.db"
            key = os.urandom(32)
            with self.assertRaises(ValueError):
                Journal(path,b"", "test","one")
            j = Journal(path,key,"test","one",quota=512)
            block = os.urandom(512)
            j.append(block)
            with self.assertRaises(ValueError):
                j.append(block)
            j.stop(["gap"])
            j.db.close()
            self.assertNotIn(block,path.read_bytes())
            j = Journal(path,key,"test","one")
            self.assertEqual(base64.b64decode(j.chunk(0)["pcm"]),block)
            self.assertEqual(j.end["warnings"],["gap"])
            j.db.close()
            with self.assertRaises(InvalidTag):
                Journal(path,key,"test","two")
            with self.assertRaises(InvalidTag):
                Journal(path,os.urandom(32),"test","one")


if __name__ == "__main__":
    unittest.main()
