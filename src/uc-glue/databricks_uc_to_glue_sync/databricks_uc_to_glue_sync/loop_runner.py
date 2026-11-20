import time
import traceback

from .config import AppConfig
from .orchestrator import SyncOrchestrator


class LoopRunner:
    def __init__(self, cfg: AppConfig, orchestrator: SyncOrchestrator) -> None:
        self._cfg = cfg
        self._orchestrator = orchestrator

    def run(self) -> None:
        print("🔄 Starting continuous Spark job loop.")
        if self._cfg.max_iterations > 0:
            print(f"🔄 Loop will stop after {self._cfg.max_iterations} iteration(s).")

        iteration = 0
        while True:
            iteration += 1
            try:
                self._orchestrator.run_once(iteration)
            except Exception as e:
                print(f"❌ Iteration {iteration}: failed with error: {e}")
                traceback.print_exc()
                if not self._cfg.continue_on_error:
                    raise

            if self._cfg.max_iterations > 0 and iteration >= self._cfg.max_iterations:
                print("🔄 Reached max_iterations, exiting loop.")
                break

            print(f"💤 Sleeping {self._cfg.loop_interval_seconds}s before next iteration.")
            time.sleep(self._cfg.loop_interval_seconds)
