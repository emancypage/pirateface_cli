"""pf work --seed, driven through run() with a scripted site: what is kept on disk and what is not. No network."""

import base64
import hashlib
import io
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import libtorrent as lt

from pirateface.fleet import heartbeat, store
from pirateface.fleet import runner as fleet
from pirateface.fleet.apply import decide
from pirateface.fleet.plan import Plan, PlanFile, PlanModel
from pirateface.seed import user
from pirateface.work import checkpoint, keep, runner, site, source, state
from pirateface.work.errors import WorkUnreachable

MIB = 1 << 20


class SeedWhatIsBuilt(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        self.fleet = root / "fleet"
        self.session = lt.session({"listen_interfaces": "127.0.0.1:0", "enable_dht": False, "enable_lsd": False})
        for target, name, value in (
            (checkpoint, "STATE_FILE", root / "work-lease.json"),
            (user, "YES", True),
            (site, "request", self.site),
            (source, "_open", self.hugging_face),
            (source, "ensure_public_repo", Mock()),
            (heartbeat, "send", Mock()),
            (heartbeat, "start", Mock()),
            (fleet, "_get_session", lambda: self.session),
            (keep, "_get_session", lambda: self.session),
        ):
            self.enterContext(patch.object(target, name, value))
        for name in ("download", "torrent_file", "torrent_status"):
            self.enterContext(patch(f"pirateface.fleet.download.api.{name}", return_value=None))
        self.enterContext(patch("pirateface.fleet.download.api.TRACKERS", ()))
        env = {"PIRATEFACE_KEY": "pfct_" + "0" * 32, "PF_NO_BLOCK_PROOFS": "1"}
        self.enterContext(patch.dict(os.environ, env))
        self.data = {"a": b"a" * 600001, "dir/b": b"b" * 32768, "empty": b""}
        self.offline, self.renewal, self.submitted, self.answer = (
            None,
            200,
            [],
            (200, {"ok": True, "status": "approved"}),
        )

    def site(self, path, key, body, timeout=120):
        if path == "/api/work/complete":
            self.submitted.append(base64.b64decode(body["torrent"]))
            return self.answer
        if "leaseId" in body:
            return self.renewal, {"ok": True}
        files = [{"path": p, "size": len(d), "sha256": hashlib.sha256(d).hexdigest()} for p, d in self.data.items()]
        return 200, {"repoId": self.repo, "revision": "abc123", "leaseId": "job", "files": files}

    def hugging_face(self, url, headers, path, start, end, timeout, pause):
        if path == self.offline:
            raise WorkUnreachable("offline")
        chunk = io.BytesIO(self.data[path][start : end + 1])
        chunk.status, chunk.geturl = 206, lambda: url
        return chunk, len(self.data[path])

    def work(self, repo="org/model", budget=100 * MIB, threads=1, seed=True):
        """One pf work --once run."""
        self.repo = repo
        args = SimpleNamespace(
            name=None, once=True, idle=1, max_size=None, max_download_rate=None, connections=1, hashing_threads=threads
        )
        args.clear_progress, args.yes = False, True
        args.seed, args.budget, args.dir = seed, budget, str(self.fleet)
        return runner.run(args, trackers_of=lambda key: ["https://t.invalid/a"])

    def held(self):
        """{(repo, path): bytes on disk} of what the manifest names."""
        held = store.Store(self.fleet)
        held.load()
        self.assertEqual(store.unrecorded(self.fleet, held.entries), [])
        return {(e.repo_id, e.path): store.file_path(self.fleet, e).read_bytes() for e in held.entries}

    def expected(self, repo="org/model"):
        return {(repo, path): data for path, data in self.data.items()}

    def test_kept_files_match_and_the_torrent_does_not_change(self):
        self.work(seed=False)
        for threads in (1, 3):
            self.work(threads=threads)
            self.assertEqual(self.held(), self.expected())
        self.assertEqual(len(set(self.submitted)), 1)

    def test_a_full_budget_keeps_what_was_built_before(self):
        self.work("org/first")
        self.work("org/second", budget=MIB)
        self.assertEqual((len(self.submitted), self.held()), (2, self.expected("org/first")))
        held = store.Store(self.fleet)
        held.load()
        built = store.built_here(self.fleet, held.entries)
        wanted = PlanModel("org/new", "f" * 40, "", (PlanFile("x", "", MIB // 2, 0, 9),))
        plan = Plan(MIB, MIB, (wanted,), tuple(built))
        self.assertTrue(decide(plan, held.entries, MIB, self.fleet).evictions)
        self.assertEqual(decide(plan, held.entries, MIB, self.fleet, built).evictions, [])

    def test_a_refused_job_leaves_nothing(self):
        self.answer = 422, {"error": "no"}
        self.assertEqual(self.work(), 1)
        self.assertEqual(self.held(), {})

    def test_a_resumed_job_is_kept_only_when_its_bytes_are_on_disk(self):
        for damaged in (True, False):
            with self.subTest(damaged=damaged):
                self.offline = "dir/b"
                with self.assertRaises(SystemExit):
                    self.work()
                if damaged:
                    next((self.fleet / keep.STAGE).rglob("a")).write_bytes(b"short")
                self.offline = None
                self.work()
                self.assertEqual(self.held(), {} if damaged else self.expected())

    def test_submitted_files_are_deleted_only_on_a_plain_refusal(self):
        """The first answer is lost. Then the lease is gone, or the resubmission is refused, or another job comes."""
        for repo, lease, saved in (("org/model", 410, True), ("org/model", 200, True), ("org/next", 200, False)):
            with self.subTest(repo=repo, lease=lease):
                self.answer, self.renewal = (0, None), 200
                with self.assertRaises(SystemExit):
                    self.work()
                if not saved:
                    state.clear(files=True)
                self.answer, self.renewal = (422, {"error": "no"}), lease
                self.assertEqual(self.work(repo), 1)
                self.assertEqual(self.held(), self.expected())
                shutil.rmtree(self.fleet)
                state.clear(files=True)

    def test_a_held_copy_that_is_not_verified_does_not_replace_the_new_one(self):
        self.work()
        next(self.fleet.rglob("a")).write_bytes(b"x" * len(self.data["a"]))
        with patch.object(keep, "_checked", return_value={}):
            self.work()
        self.assertEqual(self.held(), self.expected())

    def test_a_run_stopped_after_the_site_accepted_is_finished_by_the_next(self):
        with patch.object(keep.Keeper, "_move_in", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.work()
        self.answer = 422, {"error": "the next job is refused"}
        self.work("org/next")
        self.assertEqual(self.held(), self.expected())
        self.assertEqual(json.loads((self.fleet / "state.json").read_text())["entries"][0]["repo_id"], "org/model")

    def test_one_directory_takes_one_worker_and_no_smart_seed_beside_it(self):
        self.fleet.mkdir()
        with store.lock(self.fleet), store.lock(self.fleet), self.assertRaises(SystemExit):
            self.work()
        with store.lock(self.fleet, exclusive=True), self.assertRaises(store.DirectoryBusy):
            self.enterContext(store.lock(self.fleet))


if __name__ == "__main__":
    unittest.main()
