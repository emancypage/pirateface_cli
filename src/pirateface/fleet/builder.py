"""pf smart-seed --build: between two plan checks, take queued models one at a time with pf work's own step and keep
them in the Smart Seeding directory. Everything runs on the plan loop's thread, so only one thread changes the store."""

import contextlib
import hashlib
import math
import sys
import time
from types import SimpleNamespace

from pirateface.client import api
from pirateface.config import API
from pirateface.fleet import store
from pirateface.fleet.node import node_id
from pirateface.work import checkpoint, control, drain, keep, site, state
from pirateface.work.renewal import submission_wait
from pirateface.work.runner import LoopState, _spread, _step
from pirateface.work.runner.jobs import _release

BUILD_SHARE = 0.25  # the most of --budget that built models may take: they are never removed automatically
HOLD_SECONDS = 2 * 3600  # how long downloads leave that share free after the last listed model


def _lane(args, fleet_dir):
    """The name of this node's lease and checkpoint. The site shows it, so it carries only a hash of the node id."""
    return args.name or "seed-" + hashlib.sha256(node_id(fleet_dir).encode()).hexdigest()[:8]


class Builder:
    def __init__(self, args, key, fleet_dir, held, handles):
        self.key, self.name = key, _lane(args, fleet_dir)
        self.keeper = keep.Keeper(fleet_dir, held, args.budget, self.name)
        self.keeper.handles = handles
        self.max_rate = args.max_down  # already in bytes per second
        self.options = SimpleNamespace(name=self.name, once=False, idle=300, connections=4, hashing_threads=1)
        self.claims = contextlib.ExitStack()
        self.requested = None  # says whether a drain was requested, once this lane's checkpoint is locked
        self.loop = None  # None: read the saved lease first
        self.leased = None  # the job whose lease may still be open
        self.hold_until = time.monotonic() + HOLD_SECONDS
        self.ready = 0.0  # when the next job may be asked for
        self.said = None

    def _say(self, message, file=None):
        if message != self.said:
            print(message, file=file)
        self.said = message

    def _claim(self):
        """Lock this lane's checkpoint. Another process with the same --name may have it: downloads go on meanwhile."""
        if self.requested is None:
            try:
                self.claims.enter_context(state.lock(self.name))
            except state.CheckpointLocked:
                self._say(f"[pirateface] smart-seed: not building: another pf process uses the name {self.name}")
                return False
            self.claims.enter_context(control.running(self.name))  # the work step publishes its phase there
            self.requested = self.claims.enter_context(drain.running(self.name))
        if self.loop is None:
            saved = state.load(self.name)
            self.leased = saved["job"] if saved else self.leased
            if not (saved and saved.get("submission")) and not self.keeper.stage.exists():
                checkpoint.clear_files(self.name)  # hashes of files that are not here: such a job could not be kept
            self.loop = LoopState(saved)
        return True

    def _post(self, path, key, body, timeout=120):
        """site.request, noting which lease is open."""
        status, answer = site.request(path, key, body, timeout)
        if path == "/api/work/complete" or body.get("release"):
            self.leased = None if status else self.leased
        elif status == 200 and "leaseId" not in body:
            self.leased = answer
        return status, answer

    def _give_back(self):
        """Release the open lease and keep the progress. A submission without an answer keeps its lease to be resent."""
        with contextlib.suppress(OSError):
            saved = state.load(self.name)
            waiting = saved and saved.get("submission")
            if self.leased and not waiting and _release(self.key, self.leased, post=self._post):
                state.clear(self.name, files=False)

    def _space(self):
        """(bytes this lane has staged, bytes the next job may take including those)."""
        self.keeper.finish()
        if self.keeper._submitted():  # it could not be moved in, so another job could not be kept
            return 0, 0
        staged, free, disk = self.keeper.room()
        root, entries = self.keeper.fleet_dir, self.keeper.held.entries
        folders = [store.torrent_dir(root, infohash) for infohash in store.built_here(root, entries)]
        files = [path for folder in [*folders, root / store.STAGE] for path in folder.rglob("*") if path.is_file()]
        share = int(self.keeper.budget * BUILD_SHARE) - sum(map(store.allocated_bytes, files))
        return staged, min(share, free, disk) + staged

    def reserve(self):
        """Bytes new downloads must leave free for builds: none once no model was listed for a while."""
        staged, space = self._space()
        return space - staged if time.monotonic() < self.hold_until and space > api.MAX_TORRENT_BYTES else 0

    def wait(self, seconds):
        """Take jobs until the next plan check is due. A build that is running is finished first."""
        due = time.monotonic() + seconds
        while (now := time.monotonic()) < due:
            pending = None
            if now >= self.ready:
                try:
                    pause, pending = self._turn()
                except (Exception, SystemExit) as e:  # pf work would stop here: this node goes on seeding
                    self.loop, pause = None, None
                    self._say(f"[pirateface] smart-seed: no more builds until the next plan check: {e}", sys.stderr)
                now = time.monotonic()
                self.ready = max(due, now) if pause is None else now + pause
            nap = max(min(self.ready, due) - now, 0)
            with submission_wait(self.key, pending, self.name, self._post):
                if self.requested is None or self.requested():
                    time.sleep(nap)
                else:
                    drain.wait(math.ceil(nap), self.requested)  # returns early on a drain, to say so at once

    def _turn(self):
        """Take or resume one job. Returns (seconds to pause, or None until the next plan check; the finished
        submission whose lease must be renewed meanwhile)."""
        if not self._claim():
            return None, None
        room = self._space()[1] - api.MAX_TORRENT_BYTES  # the .torrent is saved beside the files
        pending = self.loop.pending
        submitted = pending and pending.get("submission")
        if pending and not submitted and sum(f.get("size") or 0 for f in pending["job"]["files"]) > room:
            self._give_back()
            pending = None
        if not pending and self.requested():
            self._say("Drained. No new job will be claimed.")
            return None, None
        if not pending and room <= 0:
            self._say("[pirateface] smart-seed: no space left for built models; only downloading and seeding")
            return None, None
        try:
            outcome = _step(
                self.options,
                LoopState(pending, self.loop.backoff),
                self.key,
                api.trackers(self.key),
                None if submitted else room,
                self.max_rate,
                post=self._post,
                keep=self.keeper,
            )
        finally:
            self.keeper.tidy()
        self.loop = outcome.state
        if outcome.message:
            self._say(outcome.message, sys.stderr if outcome.stderr else None)
        if outcome.sleep is None:
            self.hold_until, self.said = time.monotonic() + HOLD_SECONDS, None
            return 0, None
        pause = _spread(outcome.sleep) if outcome.spread else outcome.sleep
        return pause, outcome.state.pending if outcome.renew_submission else None


@contextlib.contextmanager
def opened(args, key, fleet_dir, held, handles):
    """The Builder for this run. On the way out it gives back a lease that is still open."""
    builder = Builder(args, key, fleet_dir, held, handles)
    print(
        "[pirateface] smart-seed: --build is on: this node also builds queued models from Hugging Face and submits "
        f"them to Pirate Face under your account, as {builder.name}. Terms: {API}/terms#model-torrent-submissions"
    )
    with builder.claims:
        try:
            builder._claim()
            builder.keeper.adopt()
        except OSError as e:
            sys.exit(f"error: could not start building: {e}")
        try:
            yield builder
        finally:
            builder._give_back()
