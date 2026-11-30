#!/usr/bin/env python3

# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import hashlib
import json
import os
import tempfile
from unittest import TestCase, mock
# import docker-to-squash as dtsq
dtsq = __import__('docker-to-squash')  # TODO: rename docker-to-squash.py as docker_to_squash.py


class Test(TestCase):
    def test_shell_command(self):
        """
        shell_command is used by many functions in docker_to_squash.py. Ensure that it works correctly.
        Prior code was not returning any values, and was not detected till PR https://github.com/apache/storm/pull/3475
        :return:
        """
        # expect success
        cmd = ["ls", "-l"]
        out, err, rc = dtsq.shell_command(cmd, True, True, True, timeout_sec=10)
        self.assertEqual(0, rc, f"Failed cmd={cmd}\nrc={rc}\nout={out}\nerr={err}")

        # expect failure, without raise_on_error the return code is returned
        for cmd in (["badcmd", "-l"], ["false"]):
            out, err, rc = dtsq.shell_command(cmd, True, True, False, timeout_sec=10)
            self.assertNotEqual(0, rc, f"Expected to fail cmd={cmd}\nrc={rc}\nout={out}\nerr={err}")

        # expect failure, with raise_on_error an exception is raised
        for cmd in (["badcmd", "-l"], ["false"]):
            with self.assertRaises(Exception, msg=f"Expected to raise cmd={cmd}"):
                dtsq.shell_command(cmd, True, True, True, timeout_sec=10)

    def test_get_image_without_tag_or_digest(self):
        cases = {
            "ubuntu": "ubuntu",
            "ubuntu:22.04": "ubuntu",
            "myorg/app:1": "myorg/app",
            "registry.example.com/team/app:1.0": "registry.example.com/team/app",
            "localhost:5000/app": "localhost:5000/app",
            "localhost:5000/team/app:1.0": "localhost:5000/team/app",
            "myorg/app@sha256:abc": "myorg/app",
            "myorg/app:1@sha256:abc": "myorg/app",
        }
        for image, expected in cases.items():
            self.assertEqual(expected, dtsq.get_image_without_tag_or_digest(image), image)

    def test_get_manifest_from_docker_image_keeps_repository_for_manifest_list(self):
        manifest_list = json.dumps({"manifests": [
            {"digest": "sha256:arm", "platform": {"architecture": "arm64"}},
            {"digest": "sha256:amd", "platform": {"architecture": "amd64"}},
        ]}).encode()
        image_manifest = json.dumps({"layers": []}).encode()
        inspected = []

        def fake_shell_command(cmd, *args, **kwargs):
            inspected.append(cmd[-1])
            return (manifest_list if len(inspected) == 1 else image_manifest), b"", 0

        # calculate_string_hash is stubbed: it is handed a str today and can't hash it on Python 3,
        # which is a separate problem from the one tested here.
        with mock.patch.object(dtsq, "shell_command", side_effect=fake_shell_command), \
                mock.patch.object(dtsq, "calculate_string_hash", return_value="hash"):
            dtsq.get_manifest_from_docker_image("docker", "registry.example.com/team/app:1.0")

        self.assertEqual(["docker://registry.example.com/team/app:1.0",
                          "docker://registry.example.com/team/app@sha256:amd"], inspected)

    def test_get_working_dir_reuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = os.path.join(tmp, "dts-work-dir")
            # pull-build calls this once per image, push-update once more later
            for _ in range(3):
                self.assertEqual(work_dir, dtsq.get_working_dir(work_dir, reuse=True))
            self.assertEqual([], os.listdir(work_dir))

    def test_get_working_dir_default_does_not_use_existing_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            # commands that clean up afterwards must not remove a directory they didn't create
            self.assertEqual(os.path.join(tmp, "docker-to-squash"), dtsq.get_working_dir(tmp))

    def test_pull_build_and_push_update_use_the_same_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = os.path.join(tmp, "dts-work-dir")
            images = ["ubuntu:22.04,ubuntu", "alpine:3.20,alpine", "busybox:1.36,busybox"]
            copied_to = []
            args = argparse.Namespace(skopeo_format="dir", pull_format="docker", images_and_tags=images,
                                      check_magic_file=False, magic_file=None, working_dir=work_dir)

            def fake_copy(pull_format, image, skopeo_format, skopeo_dir):
                os.makedirs(skopeo_dir)
                copied_to.append(skopeo_dir)

            with mock.patch.object(dtsq, "get_manifest_from_docker_image", return_value=({}, "hash")), \
                    mock.patch.object(dtsq, "get_layer_hashes_from_manifest", return_value=[]), \
                    mock.patch.object(dtsq, "get_config_hash_from_manifest", return_value="config"), \
                    mock.patch.object(dtsq, "skopeo_copy_image", side_effect=fake_copy):
                dtsq.pull_build(args)

            self.assertEqual([os.path.join(work_dir, "ubuntu:22.04"), os.path.join(work_dir, "alpine:3.20"),
                              os.path.join(work_dir, "busybox:1.36")], copied_to)

            # push-update must look for the image where pull-build left it
            seen = []
            push_args = argparse.Namespace(image_tag_to_hash="image-tag-to-hash", replication=1, force=False,
                                           images_and_tags=images[:1], bootstrap=False, working_dir=work_dir)

            def fake_local_manifest(path):
                seen.append(path)
                raise RuntimeError("stop after the lookup")

            with mock.patch.object(dtsq, "populate_tag_dicts", return_value=({}, {}, "hash")), \
                    mock.patch.object(dtsq, "get_local_manifest_from_path", side_effect=fake_local_manifest):
                with self.assertRaisesRegex(RuntimeError, "stop after the lookup"):
                    dtsq.push_update(push_args)
            self.assertEqual([os.path.join(work_dir, "ubuntu:22.04", "manifest.json")], seen)

    def test_pull_build_keeps_existing_skopeo_dir_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = os.path.join(tmp, "dts-work-dir")
            skopeo_dir = os.path.join(work_dir, "ubuntu:22.04")
            os.makedirs(skopeo_dir)
            leftover = os.path.join(skopeo_dir, "layer.sqsh")
            with open(leftover, "w") as f:
                f.write("previous-run")

            args = argparse.Namespace(skopeo_format="dir", pull_format="docker",
                                      images_and_tags=["ubuntu:22.04,ubuntu"],
                                      check_magic_file=False, magic_file=None, working_dir=work_dir)

            with mock.patch.object(dtsq, "get_manifest_from_docker_image", return_value=({}, "hash")), \
                    mock.patch.object(dtsq, "get_layer_hashes_from_manifest", return_value=[]), \
                    mock.patch.object(dtsq, "get_config_hash_from_manifest", return_value="config"), \
                    mock.patch.object(dtsq, "skopeo_copy_image", side_effect=RuntimeError("copy failed")):
                with self.assertRaisesRegex(RuntimeError, "copy failed"):
                    dtsq.pull_build(args)

            self.assertTrue(os.path.isdir(skopeo_dir))
            self.assertTrue(os.path.isfile(leftover))
            with open(leftover) as f:
                self.assertEqual("previous-run", f.read())

    def test_pull_build_removes_skopeo_dir_created_this_run_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = os.path.join(tmp, "dts-work-dir")
            skopeo_dir = os.path.join(work_dir, "ubuntu:22.04")
            args = argparse.Namespace(skopeo_format="dir", pull_format="docker",
                                      images_and_tags=["ubuntu:22.04,ubuntu"],
                                      check_magic_file=False, magic_file=None, working_dir=work_dir)

            def fake_copy(pull_format, image, skopeo_format, dest):
                os.makedirs(dest)
                raise RuntimeError("copy failed")

            with mock.patch.object(dtsq, "get_manifest_from_docker_image", return_value=({}, "hash")), \
                    mock.patch.object(dtsq, "get_layer_hashes_from_manifest", return_value=[]), \
                    mock.patch.object(dtsq, "get_config_hash_from_manifest", return_value="config"), \
                    mock.patch.object(dtsq, "skopeo_copy_image", side_effect=fake_copy):
                with self.assertRaisesRegex(RuntimeError, "copy failed"):
                    dtsq.pull_build(args)

            self.assertFalse(os.path.exists(skopeo_dir))

    def test_push_update_keeps_existing_tag_file_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = os.path.join(tmp, "dts-work-dir")
            os.makedirs(work_dir)
            tag_file = os.path.join(work_dir, "image-tag-to-hash")
            with open(tag_file, "w") as f:
                f.write("previous-run")

            push_args = argparse.Namespace(image_tag_to_hash="image-tag-to-hash", replication=1, force=False,
                                           images_and_tags=["ubuntu:22.04,ubuntu"], bootstrap=False,
                                           working_dir=work_dir)

            with mock.patch.object(dtsq, "populate_tag_dicts", side_effect=RuntimeError("download failed")):
                with self.assertRaisesRegex(RuntimeError, "download failed"):
                    dtsq.push_update(push_args)

            self.assertTrue(os.path.isfile(tag_file))
            with open(tag_file) as f:
                self.assertEqual("previous-run", f.read())

    def test_push_update_removes_tag_file_created_this_run_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            work_dir = os.path.join(tmp, "dts-work-dir")
            os.makedirs(work_dir)
            tag_file = os.path.join(work_dir, "image-tag-to-hash")

            def fake_populate(image_tag_to_hash, local_image_tag_to_hash):
                with open(local_image_tag_to_hash, "w") as f:
                    f.write("downloaded")
                raise RuntimeError("download failed")

            push_args = argparse.Namespace(image_tag_to_hash="image-tag-to-hash", replication=1, force=False,
                                           images_and_tags=["ubuntu:22.04,ubuntu"], bootstrap=False,
                                           working_dir=work_dir)

            with mock.patch.object(dtsq, "populate_tag_dicts", side_effect=fake_populate):
                with self.assertRaisesRegex(RuntimeError, "download failed"):
                    dtsq.push_update(push_args)

            self.assertFalse(os.path.exists(tag_file))

    def test_check_dependencies_uses_mksquashfs_from_path(self):
        """check_dependencies should probe mksquashfs via PATH, not a hard-coded /usr/sbin path."""
        found = "/usr/bin/mksquashfs"
        commands = []

        def fake_shell_command(command, *args, **kwargs):
            commands.append(list(command))
            return b"", b"", 0

        with mock.patch.object(dtsq.shutil, "which", return_value=found) as which_mock, \
                mock.patch.object(dtsq, "shell_command", side_effect=fake_shell_command):
            self.assertEqual(0, dtsq.check_dependencies())

        which_mock.assert_called_with("mksquashfs")
        mksquashfs_cmds = [cmd for cmd in commands if cmd and cmd[0].endswith("mksquashfs")]
        self.assertEqual([[found, "-version"]], mksquashfs_cmds)
        self.assertFalse(any(cmd and cmd[0] == "/usr/sbin/mksquashfs" for cmd in commands))

    def test_check_dependencies_fails_when_mksquashfs_missing(self):
        def fake_shell_command(command, *args, **kwargs):
            return b"", b"", 0

        with mock.patch.object(dtsq.shutil, "which", return_value=None), \
                mock.patch.object(dtsq, "shell_command", side_effect=fake_shell_command):
            self.assertEqual(1, dtsq.check_dependencies())

    def test_calculate_bytes_hash_matches_hashlib(self):
        """
        Manifest hashes must be computed over the raw manifest bytes, not over
        str(bytes) (which hashes the literal "b'...'" repr and produces wrong hashes).
        """
        manifest = b'{"schemaVersion":2,"config":{"digest":"sha256:abc"}}'
        expected = hashlib.sha256(manifest).hexdigest()
        self.assertEqual(expected, dtsq.calculate_bytes_hash(manifest))
        # The old code hashed str(manifest); that must NOT equal the real hash.
        self.assertNotEqual(expected, dtsq.calculate_string_hash(str(manifest)))
        # The str helper still agrees with the bytes helper for real text.
        self.assertEqual(expected, dtsq.calculate_string_hash(manifest.decode("utf-8")))

    def test_decode_output(self):
        self.assertEqual("root:root", dtsq.decode_output(b"root:root\n").strip())
        self.assertEqual("", dtsq.decode_output(None))
        self.assertEqual("already text", dtsq.decode_output("already text"))

    def test_read_write_image_tag_to_hash_round_trip(self):
        """
        The tag file written by write_local_image_tag_to_hash must read back
        identically. Before the fix, read_image_tag_to_hash did str(line) on
        bytes, mangling every entry (e.g. "b'img:hash\\n'") so the hash failed
        validation and the entry was silently skipped.
        """
        manifest_hash = hashlib.sha256(b"fake-manifest").hexdigest()
        other_hash = hashlib.sha256(b"other-manifest").hexdigest()
        hash_to_tags = {
            manifest_hash: (["img:latest", "img:1.0"], ["first upload"]),
            other_hash: (["img:2.0"], []),
        }
        with tempfile.TemporaryDirectory() as tmp_dir:
            tag_file = os.path.join(tmp_dir, "image-tag-to-hash")
            dtsq.write_local_image_tag_to_hash(tag_file, hash_to_tags)
            read_hash_to_tags, read_tag_to_hash = dtsq.read_image_tag_to_hash(tag_file)
        self.assertEqual(sorted(["img:1.0", "img:latest"]),
                         sorted(read_hash_to_tags[manifest_hash][0]))
        self.assertEqual(["first upload"], read_hash_to_tags[manifest_hash][1])
        self.assertEqual(["img:2.0"], read_hash_to_tags[other_hash][0])
        self.assertEqual(manifest_hash, read_tag_to_hash["img:latest"])
        self.assertEqual(manifest_hash, read_tag_to_hash["img:1.0"])
        self.assertEqual(other_hash, read_tag_to_hash["img:2.0"])

