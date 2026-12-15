import { hostname } from "node:os"

import { defineTask, runWorker } from "@cellodotdev/cello-sdk"

// A single-task worker handles one "enrich" task, then exits; its exit status tells the Job how the task ended.
const enrich = defineTask({
  name: "enrich",
  handler: (input: unknown, { task, logger }) => {
    logger.info("task finished", { task: task.name, id: task.id, attempt: task.attempt })
    return { lang: "typescript", pod: hostname(), input }
  },
})

process.exit(await runWorker({ lifecycle: "single-task" }, (worker) => worker.register(enrich)))
